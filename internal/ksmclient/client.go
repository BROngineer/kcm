// Copyright 2026
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ksmclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/k0rdent/ksm-provider-api/api/provider"
)

// DefaultTimeout is higher than the default request timeout of the adapter
// (30s), so that kcm gets the 503 Problem of the adapter.
const DefaultTimeout = 35 * time.Second

// ErrUnauthorized means that the adapter rejected the token of kcm.
var ErrUnauthorized = errors.New("the adapter rejected the token of kcm")

type Config struct {
	Tokens TokenSource
	// Endpoint is the base URL of the adapter.
	Endpoint string
	// Audience is the audience of the kcm token.
	Audience string
	// CABundle is the PEM of the CA that issued the serving certificate of the adapter.
	CABundle []byte
	// Timeout of one request. Zero means DefaultTimeout.
	Timeout time.Duration
}

// StatusError is a response of the adapter with an unexpected status code.
type StatusError struct {
	Detail string
	Code   int
}

func (e *StatusError) Error() string {
	if e.Detail == "" {
		return fmt.Sprintf("the adapter returned %d", e.Code)
	}
	return fmt.Sprintf("the adapter returned %d: %s", e.Code, e.Detail)
}

// Client calls one adapter.
type Client struct {
	api      *provider.Client
	tokens   TokenSource
	audience string
}

func New(cfg Config) (*Client, error) {
	var errs []error
	if cfg.Endpoint == "" {
		errs = append(errs, errors.New("endpoint is required"))
	}
	if cfg.Audience == "" {
		errs = append(errs, errors.New("audience is required"))
	}
	if cfg.Tokens == nil {
		errs = append(errs, errors.New("token source is required"))
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(cfg.CABundle) {
		errs = append(errs, errors.New("the CA bundle has no PEM certificates"))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = DefaultTimeout
	}
	defaultTransport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("the default HTTP transport is not an *http.Transport")
	}
	// The clone keeps the proxy settings and the connection limits of the default transport.
	transport := defaultTransport.Clone()
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool}

	api, err := provider.NewClient(cfg.Endpoint,
		provider.WithHTTPClient(&http.Client{Transport: transport, Timeout: timeout}))
	if err != nil {
		return nil, err
	}
	return &Client{api: api, tokens: cfg.Tokens, audience: cfg.Audience}, nil
}

// Capabilities returns the capabilities and the version from the
// KSM-API-Version header. The caller checks the compatibility.
func (c *Client) Capabilities(ctx context.Context) (provider.Capabilities, string, error) {
	rsp, err := c.do(ctx, func(auth provider.RequestEditorFn) (*http.Response, error) {
		return c.api.GetCapabilities(ctx, auth)
	})
	if err != nil {
		return provider.Capabilities{}, "", err
	}
	defer func() { _ = rsp.Body.Close() }()
	resp, err := provider.ParseGetCapabilitiesResponse(rsp)
	if err != nil {
		return provider.Capabilities{}, "", fmt.Errorf("parse the capabilities: %w", err)
	}
	if resp.JSON200 == nil || resp.Headers200 == nil {
		return provider.Capabilities{}, "", errors.New("the adapter returned 200 without capabilities")
	}
	return *resp.JSON200, resp.Headers200.KSMAPIVersion, nil
}

// do returns only a 200 response. It checks the status before the generated
// parser reads the response, because a response of a proxy has no
// KSM-API-Version header and the parser rejects it. After a 401 it sends the
// request again with a new token, because the cached token can be revoked
// before it expires.
func (c *Client) do(ctx context.Context, call func(provider.RequestEditorFn) (*http.Response, error)) (*http.Response, error) {
	rsp, err := c.callWithToken(ctx, call)
	if err == nil && rsp.StatusCode == http.StatusUnauthorized {
		_ = rsp.Body.Close()
		c.tokens.Forget(c.audience)
		rsp, err = c.callWithToken(ctx, call)
	}
	if err != nil {
		return nil, err
	}
	if rsp.StatusCode == http.StatusOK {
		return rsp, nil
	}

	statusErr := readStatusError(rsp)
	switch rsp.StatusCode {
	case http.StatusUnauthorized:
		c.tokens.Forget(c.audience)
		return nil, fmt.Errorf("%w: %w", ErrUnauthorized, statusErr)
	case http.StatusForbidden:
		return nil, fmt.Errorf("%w: %w", ErrUnauthorized, statusErr)
	default:
		return nil, statusErr
	}
}

func (c *Client) callWithToken(ctx context.Context, call func(provider.RequestEditorFn) (*http.Response, error)) (*http.Response, error) {
	token, err := c.tokens.Token(ctx, c.audience)
	if err != nil {
		return nil, err
	}
	return call(func(_ context.Context, req *http.Request) error {
		req.Header.Set("Authorization", "Bearer "+token)
		return nil
	})
}

// The body of an error is small, so the limit only protects kcm from a wrong endpoint.
const maxErrorBody = 64 << 10

func readStatusError(rsp *http.Response) *StatusError {
	defer func() { _ = rsp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(rsp.Body, maxErrorBody))
	var problem struct {
		Detail string `json:"detail"`
	}
	_ = json.Unmarshal(body, &problem)
	return &StatusError{Code: rsp.StatusCode, Detail: problem.Detail}
}

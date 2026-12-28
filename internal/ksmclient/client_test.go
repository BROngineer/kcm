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
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/k0rdent/ksm-provider-api/api/capabilities"
	"github.com/k0rdent/ksm-provider-api/api/provider"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/K0rdent/kcm/test/util/tlstest"
)

const testAudience = "ksm-provider-test"

func TestClientCapabilities(t *testing.T) {
	t.Parallel()

	type step struct {
		token     string
		code      int
		noVersion bool
	}
	cases := map[string]struct {
		steps        []step
		wantErr      error
		wantCode     int
		wantRequests int
		wantForgets  int
	}{
		"ok":                     {steps: []step{{code: http.StatusOK, token: "t1"}}, wantRequests: 1},
		"401 then ok":            {steps: []step{{code: http.StatusUnauthorized}, {code: http.StatusOK, token: "t2"}}, wantRequests: 2, wantForgets: 1},
		"401 twice":              {steps: []step{{code: http.StatusUnauthorized}, {code: http.StatusUnauthorized}}, wantErr: ErrUnauthorized, wantRequests: 2, wantForgets: 2},
		"403 is not retried":     {steps: []step{{code: http.StatusForbidden}}, wantErr: ErrUnauthorized, wantRequests: 1},
		"500 gives status error": {steps: []step{{code: http.StatusInternalServerError}}, wantCode: http.StatusInternalServerError, wantRequests: 1},
		"403 of a proxy":         {steps: []step{{code: http.StatusForbidden, noVersion: true}}, wantErr: ErrUnauthorized, wantRequests: 1},
		"502 of a proxy":         {steps: []step{{code: http.StatusBadGateway, noVersion: true}}, wantCode: http.StatusBadGateway, wantRequests: 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var mu sync.Mutex
			var requests int
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				s := tc.steps[requests]
				requests++
				mu.Unlock()
				assert.Equal(t, "/v1/capabilities", r.URL.Path)
				if !s.noVersion {
					w.Header().Set("Ksm-Api-Version", "0.2.0")
				}
				if s.code != http.StatusOK {
					w.Header().Set("Content-Type", "application/problem+json")
					w.WriteHeader(s.code)
					if s.noVersion {
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"title": http.StatusText(s.code), "status": s.code, "detail": "test"})
					return
				}
				assert.Equal(t, "Bearer "+s.token, r.Header.Get("Authorization"))
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(provider.Capabilities{ApiVersions: []string{"0.2.0"}, Features: capabilities.Baseline})
			}))
			t.Cleanup(srv.Close)

			tokens := &fakeTokens{tokens: []string{"t1", "t2", "t3"}}
			c, err := New(Config{Endpoint: srv.URL, Audience: testAudience, CABundle: serverCA(srv), Tokens: tokens})
			require.NoError(t, err)

			caps, version, err := c.Capabilities(t.Context())
			require.Equal(t, tc.wantRequests, requests)
			require.Equal(t, tc.wantForgets, tokens.forgets)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.wantCode != 0:
				var statusErr *StatusError
				require.ErrorAs(t, err, &statusErr)
				require.Equal(t, tc.wantCode, statusErr.Code)
			default:
				require.NoError(t, err)
				require.Equal(t, "0.2.0", version)
				require.Equal(t, capabilities.Baseline, caps.Features)
			}
		})
	}
}

func TestClientRejectsOtherCA(t *testing.T) {
	t.Parallel()

	srv := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)

	c, err := New(Config{Endpoint: srv.URL, Audience: testAudience, CABundle: tlstest.CA(t), Tokens: &fakeTokens{tokens: []string{"t1"}}})
	require.NoError(t, err)
	_, _, err = c.Capabilities(t.Context())
	var certErr *tls.CertificateVerificationError
	require.ErrorAs(t, err, &certErr)
}

func TestClientRequiresTLS13(t *testing.T) {
	t.Parallel()

	srv := httptest.NewUnstartedServer(http.NotFoundHandler())
	srv.TLS = &tls.Config{MaxVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	c, err := New(Config{Endpoint: srv.URL, Audience: testAudience, CABundle: serverCA(srv), Tokens: &fakeTokens{tokens: []string{"t1"}}})
	require.NoError(t, err)
	_, _, err = c.Capabilities(t.Context())
	require.ErrorContains(t, err, "protocol version")
}

func TestNewValidatesConfig(t *testing.T) {
	t.Parallel()

	tokens := &fakeTokens{}
	ca := []byte("-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n")
	cases := map[string]Config{
		"no endpoint":    {Audience: testAudience, CABundle: ca, Tokens: tokens},
		"no audience":    {Endpoint: "https://a.b.svc", CABundle: ca, Tokens: tokens},
		"no tokens":      {Endpoint: "https://a.b.svc", Audience: testAudience, CABundle: ca},
		"no certificate": {Endpoint: "https://a.b.svc", Audience: testAudience, CABundle: []byte("not a pem"), Tokens: tokens},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := New(cfg)
			require.Error(t, err)
		})
	}
}

type fakeTokens struct {
	mu      sync.Mutex
	tokens  []string
	next    int
	forgets int
}

func (f *fakeTokens) Token(context.Context, string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tokens[f.next], nil
}

func (f *fakeTokens) Forget(string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forgets++
	f.next++
}

func serverCA(srv *httptest.Server) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
}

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
	"fmt"
	"sync"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
)

// The API server does not issue a token for less than 10 minutes.
const tokenExpirationSeconds = 600

// TokenSource gives the token of kcm for the audience of an adapter.
type TokenSource interface {
	Token(ctx context.Context, audience string) (string, error)
	// Forget removes the cached token, so that the next call to Token requests a new one.
	Forget(audience string)
}

// ServiceAccountTokenSource requests the tokens of the kcm ServiceAccount with
// the TokenRequest API. It keeps one token for each audience.
type ServiceAccountTokenSource struct {
	accounts corev1client.ServiceAccountInterface
	now      func() time.Time
	tokens   map[string]cachedToken
	name     string
	mu       sync.Mutex
}

type cachedToken struct {
	refreshAt time.Time
	token     string
}

func NewServiceAccountTokenSource(accounts corev1client.ServiceAccountsGetter, namespace, name string) *ServiceAccountTokenSource {
	return &ServiceAccountTokenSource{
		accounts: accounts.ServiceAccounts(namespace),
		name:     name,
		now:      time.Now,
		tokens:   make(map[string]cachedToken),
	}
}

func (s *ServiceAccountTokenSource) Token(ctx context.Context, audience string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	if t, ok := s.tokens[audience]; ok && now.Before(t.refreshAt) {
		return t.token, nil
	}
	resp, err := s.accounts.CreateToken(ctx, s.name, &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			Audiences:         []string{audience},
			ExpirationSeconds: new(int64(tokenExpirationSeconds)),
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("request a token for the audience %q: %w", audience, err)
	}
	// A new token at 80% of the lifetime leaves time for a slow request.
	lifetime := resp.Status.ExpirationTimestamp.Sub(now)
	s.tokens[audience] = cachedToken{token: resp.Status.Token, refreshAt: now.Add(lifetime * 4 / 5)}
	return resp.Status.Token, nil
}

func (s *ServiceAccountTokenSource) Forget(audience string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tokens, audience)
}

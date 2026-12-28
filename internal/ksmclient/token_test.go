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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestServiceAccountTokenSource(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	var requests []*authenticationv1.TokenRequest
	clientset := kubefake.NewClientset()
	clientset.PrependReactor("create", "serviceaccounts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		require.True(t, ok)
		require.Equal(t, "token", create.GetSubresource())
		require.Equal(t, "kcm-system", create.GetNamespace())
		req, ok := create.GetObject().(*authenticationv1.TokenRequest)
		require.True(t, ok)
		requests = append(requests, req)
		resp := req.DeepCopy()
		resp.Status = authenticationv1.TokenRequestStatus{
			Token:               "token-" + req.Spec.Audiences[0] + "-" + string(rune('0'+len(requests))),
			ExpirationTimestamp: metav1.NewTime(now.Add(10 * time.Minute)),
		}
		return true, resp, nil
	})

	ts := NewServiceAccountTokenSource(clientset.CoreV1(), "kcm-system", "kcm-controller-manager")
	ts.now = func() time.Time { return now }

	token, err := ts.Token(t.Context(), "adapter-a")
	require.NoError(t, err)
	require.Equal(t, "token-adapter-a-1", token)
	require.Len(t, requests, 1)
	require.Equal(t, []string{"adapter-a"}, requests[0].Spec.Audiences)
	require.NotNil(t, requests[0].Spec.ExpirationSeconds)
	require.Equal(t, int64(tokenExpirationSeconds), *requests[0].Spec.ExpirationSeconds)

	token, err = ts.Token(t.Context(), "adapter-a")
	require.NoError(t, err)
	require.Equal(t, "token-adapter-a-1", token, "the cached token is used")

	token, err = ts.Token(t.Context(), "adapter-b")
	require.NoError(t, err)
	require.Equal(t, "token-adapter-b-2", token, "each audience has its own token")

	now = now.Add(9 * time.Minute)
	token, err = ts.Token(t.Context(), "adapter-a")
	require.NoError(t, err)
	require.Equal(t, "token-adapter-a-3", token, "a token close to the expiry is requested again")

	ts.Forget("adapter-a")
	token, err = ts.Token(t.Context(), "adapter-a")
	require.NoError(t, err)
	require.Equal(t, "token-adapter-a-4", token, "a forgotten token is requested again")
}

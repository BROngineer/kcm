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

package statemanagementprovider

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/k0rdent/ksm-provider-api/api/capabilities"
	"github.com/k0rdent/ksm-provider-api/api/provider"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	kcmv1 "github.com/K0rdent/kcm/api/v1beta1"
	"github.com/K0rdent/kcm/internal/ksmclient"
	"github.com/K0rdent/kcm/test/util/tlstest"
)

const (
	caSecretName = "adapter-tls"
	caSecretKey  = "ca.crt"
	audience     = "ksm-provider-test"
)

func TestReconciler_endpoint(t *testing.T) {
	t.Parallel()

	version, err := ksmclient.Version()
	require.NoError(t, err)
	otherMinor := semver.MustParse(version).IncMinor().String()

	type adapter struct {
		code     int
		version  string
		features []string
	}
	cases := map[string]struct {
		adapter      adapter
		noSecret     bool
		secretData   map[string][]byte
		noAudience   bool
		adapterDown  bool
		oldCondition string
		want         endpointWant
	}{
		"compatible": {
			adapter: adapter{code: http.StatusOK, version: version, features: capabilities.Baseline},
			want: endpointWant{
				reachable: metav1.ConditionTrue, reachableReason: kcmv1.StateManagementProviderReachableReason,
				compatible: metav1.ConditionTrue, compatReason: kcmv1.StateManagementProviderCompatibleReason,
				ready: true, apiVersion: version,
			},
		},
		"adapter mode conditions are removed": {
			adapter:      adapter{code: http.StatusOK, version: version, features: capabilities.Baseline},
			oldCondition: kcmv1.StateManagementProviderRBACCondition,
			want: endpointWant{
				reachable: metav1.ConditionTrue, reachableReason: kcmv1.StateManagementProviderReachableReason,
				compatible: metav1.ConditionTrue, compatReason: kcmv1.StateManagementProviderCompatibleReason,
				ready: true, apiVersion: version,
			},
		},
		"other minor version": {
			adapter: adapter{code: http.StatusOK, version: otherMinor, features: capabilities.Baseline},
			want: endpointWant{
				reachable: metav1.ConditionTrue, reachableReason: kcmv1.StateManagementProviderReachableReason,
				compatible: metav1.ConditionFalse, compatReason: kcmv1.StateManagementProviderIncompatibleVersionReason,
				apiVersion: otherMinor,
			},
		},
		"baseline feature missing": {
			adapter: adapter{code: http.StatusOK, version: version, features: capabilities.Baseline[1:]},
			want: endpointWant{
				reachable: metav1.ConditionTrue, reachableReason: kcmv1.StateManagementProviderReachableReason,
				compatible: metav1.ConditionFalse, compatReason: kcmv1.StateManagementProviderMissingBaselineFeaturesReason,
				apiVersion: version,
			},
		},
		"secret not found": {
			noSecret: true,
			want:     unreachable(kcmv1.StateManagementProviderCABundleNotFoundReason),
		},
		"key not found": {
			secretData: map[string][]byte{"tls.crt": []byte("x")},
			want:       unreachable(kcmv1.StateManagementProviderCABundleNotFoundReason),
		},
		"no certificate in the key": {
			secretData: map[string][]byte{caSecretKey: []byte("not a pem")},
			want:       unreachable(kcmv1.StateManagementProviderCABundleInvalidReason),
		},
		"no audience": {
			noAudience: true,
			want:       unreachable(kcmv1.StateManagementProviderInvalidSpecReason),
		},
		"token rejected": {
			adapter: adapter{code: http.StatusForbidden},
			want:    unreachable(kcmv1.StateManagementProviderUnauthorizedReason),
		},
		"adapter error": {
			adapter: adapter{code: http.StatusServiceUnavailable},
			want:    unreachable(kcmv1.StateManagementProviderUnreachableReason),
		},
		"adapter down": {
			adapterDown: true,
			want:        unreachable(kcmv1.StateManagementProviderUnreachableReason),
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Ksm-Api-Version", tc.adapter.version)
				if tc.adapter.code != http.StatusOK {
					w.WriteHeader(tc.adapter.code)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(provider.Capabilities{ApiVersions: []string{tc.adapter.version}, Features: tc.adapter.features})
			}))
			t.Cleanup(srv.Close)
			if tc.adapterDown {
				srv.Close()
			}

			smp := endpointProvider(srv.URL)
			if tc.noAudience {
				smp.Spec.Audience = ""
			}
			if tc.oldCondition != "" {
				smp.Status.Conditions = []metav1.Condition{{Type: tc.oldCondition, Status: metav1.ConditionFalse, Reason: "Old"}}
			}
			var objects []client.Object
			if !tc.noSecret {
				data := tc.secretData
				if data == nil {
					data = map[string][]byte{caSecretKey: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})}
				}
				objects = append(objects, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: caSecretName, Namespace: systemNamespace}, Data: data})
			}

			c := endpointClient(t, append([]client.Object{smp}, objects...)...)
			r := endpointReconciler(c)
			_, err := r.Reconcile(t.Context(), ctrlRequest(smp))
			require.NoError(t, err)

			got := new(kcmv1.StateManagementProvider)
			require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(smp), got))
			require.Len(t, got.Status.Conditions, 2, "only the conditions of the endpoint mode")
			assertCondition(t, got, kcmv1.StateManagementProviderReachableCondition, tc.want.reachable, tc.want.reachableReason)
			assertCondition(t, got, kcmv1.StateManagementProviderCompatibleCondition, tc.want.compatible, tc.want.compatReason)
			require.Equal(t, tc.want.ready, got.Status.Ready)
			require.Equal(t, tc.want.apiVersion, got.Status.APIVersion)
			if tc.want.apiVersion != "" {
				require.Equal(t, tc.adapter.features, got.Status.Features)
			}
		})
	}
}

type endpointWant struct {
	reachable       metav1.ConditionStatus
	reachableReason string
	compatible      metav1.ConditionStatus
	compatReason    string
	apiVersion      string
	ready           bool
}

func unreachable(reason string) endpointWant {
	return endpointWant{
		reachable: metav1.ConditionFalse, reachableReason: reason,
		compatible: metav1.ConditionUnknown, compatReason: kcmv1.StateManagementProviderCompatibilityUnknownReason,
	}
}

func TestReconciler_providersForSecret(t *testing.T) {
	t.Parallel()

	uses := endpointProvider("https://a.kcm-system.svc")
	other := endpointProvider("https://b.kcm-system.svc")
	other.Name = "other"
	other.Spec.CABundle = &kcmv1.AdapterCABundleKeySelector{Name: "other-tls", Namespace: systemNamespace, Key: caSecretKey}
	c := endpointClient(t, uses, other)
	r := endpointReconciler(c)

	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: caSecretName, Namespace: systemNamespace}}
	requests := r.providersForSecret(t.Context(), secret)
	require.Equal(t, []ctrl.Request{ctrlRequest(uses)}, requests)
}

func TestAdapterClients(t *testing.T) {
	t.Parallel()

	clients := newAdapterClients()
	cfg := ksmclient.Config{Endpoint: "https://a.kcm-system.svc", Audience: audience, CABundle: tlstest.CA(t), Tokens: fakeTokens{}}
	first, err := clients.get("p", cfg)
	require.NoError(t, err)
	same, err := clients.get("p", cfg)
	require.NoError(t, err)
	require.Same(t, first, same, "the same config gives the cached client")

	cfg.CABundle = tlstest.CA(t)
	rotated, err := clients.get("p", cfg)
	require.NoError(t, err)
	require.NotSame(t, first, rotated, "a new CA gives a new client")

	clients.forget("p")
	again, err := clients.get("p", cfg)
	require.NoError(t, err)
	require.NotSame(t, rotated, again, "a forgotten client is created again")
}

func ctrlRequest(smp *kcmv1.StateManagementProvider) ctrl.Request {
	return ctrl.Request{NamespacedName: client.ObjectKeyFromObject(smp)}
}

func endpointProvider(endpoint string) *kcmv1.StateManagementProvider {
	return &kcmv1.StateManagementProvider{
		ObjectMeta: metav1.ObjectMeta{Name: stateManagementProviderName, Generation: 1},
		Spec: kcmv1.StateManagementProviderSpec{
			Endpoint: endpoint,
			Audience: audience,
			CABundle: &kcmv1.AdapterCABundleKeySelector{Name: caSecretName, Namespace: systemNamespace, Key: caSecretKey},
		},
	}
}

func endpointClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	return clientfake.NewClientBuilder().
		WithScheme(scheme(t)).
		WithObjects(objects...).
		WithStatusSubresource(&kcmv1.StateManagementProvider{}).
		WithIndex(&kcmv1.StateManagementProvider{}, kcmv1.StateManagementProviderCABundleIndexKey, kcmv1.ExtractStateManagementProviderCABundle).
		Build()
}

func endpointReconciler(c client.Client) *Reconciler {
	return &Reconciler{
		Client:          c,
		SystemNamespace: systemNamespace,
		timeFunc:        func() time.Time { return time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC) },
		tokens:          fakeTokens{},
		clients:         newAdapterClients(),
	}
}

func assertCondition(t *testing.T, smp *kcmv1.StateManagementProvider, condType string, status metav1.ConditionStatus, reason string) {
	t.Helper()
	c := apimeta.FindStatusCondition(smp.Status.Conditions, condType)
	require.NotNil(t, c, "condition %s", condType)
	require.Equal(t, status, c.Status, "status of %s: %s", condType, c.Message)
	require.Equal(t, reason, c.Reason, "reason of %s: %s", condType, c.Message)
}

type fakeTokens struct{}

func (fakeTokens) Token(context.Context, string) (string, error) { return "token", nil }

func (fakeTokens) Forget(string) {}

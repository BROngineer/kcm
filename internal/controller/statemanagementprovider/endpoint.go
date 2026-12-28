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
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/k0rdent/ksm-provider-api/api/provider"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kcmv1 "github.com/K0rdent/kcm/api/v1beta1"
	"github.com/K0rdent/kcm/internal/ksmclient"
)

// The reconcile polls the adapter, so one call must not block a worker for
// the full request timeout of the client.
const capabilitiesTimeout = 10 * time.Second

var (
	adapterModeConditions = []string{
		kcmv1.StateManagementProviderRBACCondition,
		kcmv1.StateManagementProviderAdapterCondition,
		kcmv1.StateManagementProviderProvisionerCondition,
		kcmv1.StateManagementProviderProvisionerCRDsCondition,
	}
	endpointModeConditions = []string{
		kcmv1.StateManagementProviderReachableCondition,
		kcmv1.StateManagementProviderCompatibleCondition,
	}
)

// reachError has the reason of the Reachable condition.
type reachError struct {
	err    error
	reason string
}

func (e *reachError) Error() string { return e.err.Error() }

func (e *reachError) Unwrap() error { return e.err }

// reconcileEndpoint gets the capabilities of the adapter and sets the
// Reachable and Compatible conditions. A failure is a condition, not an
// error, so that the next poll happens at the usual interval.
func (r *Reconciler) reconcileEndpoint(ctx context.Context, smp *kcmv1.StateManagementProvider) {
	now := r.timeFunc()
	removeConditions(smp, adapterModeConditions)

	caps, version, err := r.capabilities(ctx, smp)
	if err != nil {
		ctrl.LoggerFrom(ctx).Info("Adapter is not reachable", "error", err.Error())
		reason := kcmv1.StateManagementProviderUnreachableReason
		if re, ok := errors.AsType[*reachError](err); ok {
			reason = re.reason
		}
		setCondition(smp, kcmv1.StateManagementProviderReachableCondition, metav1.ConditionFalse, reason, err.Error(), now)
		setCondition(smp, kcmv1.StateManagementProviderCompatibleCondition, metav1.ConditionUnknown,
			kcmv1.StateManagementProviderCompatibilityUnknownReason, "the adapter is not reachable", now)
		return
	}

	setCondition(smp, kcmv1.StateManagementProviderReachableCondition, metav1.ConditionTrue,
		kcmv1.StateManagementProviderReachableReason, emptyConditionMessage, now)
	smp.Status.APIVersion = version
	smp.Status.Features = caps.Features

	switch err := ksmclient.CheckCompatible(version, caps.Features); {
	case err == nil:
		setCondition(smp, kcmv1.StateManagementProviderCompatibleCondition, metav1.ConditionTrue,
			kcmv1.StateManagementProviderCompatibleReason, emptyConditionMessage, now)
	case errors.Is(err, ksmclient.ErrMissingFeatures):
		setCondition(smp, kcmv1.StateManagementProviderCompatibleCondition, metav1.ConditionFalse,
			kcmv1.StateManagementProviderMissingBaselineFeaturesReason, err.Error(), now)
	default:
		setCondition(smp, kcmv1.StateManagementProviderCompatibleCondition, metav1.ConditionFalse,
			kcmv1.StateManagementProviderIncompatibleVersionReason, err.Error(), now)
	}
}

func (r *Reconciler) capabilities(ctx context.Context, smp *kcmv1.StateManagementProvider) (caps provider.Capabilities, version string, err error) {
	if smp.Spec.Audience == "" || smp.Spec.CABundle == nil {
		return caps, "", &reachError{err: errors.New("audience and caBundle are required with endpoint"), reason: kcmv1.StateManagementProviderInvalidSpecReason}
	}
	ca, err := r.caBundle(ctx, smp.Spec.CABundle)
	if err != nil {
		return caps, "", err
	}
	c, err := r.clients.get(smp.Name, ksmclient.Config{
		Endpoint: smp.Spec.Endpoint,
		Audience: smp.Spec.Audience,
		CABundle: ca,
		Tokens:   r.tokens,
	})
	if err != nil {
		return caps, "", &reachError{err: err, reason: kcmv1.StateManagementProviderCABundleInvalidReason}
	}

	ctx, cancel := context.WithTimeout(ctx, capabilitiesTimeout)
	defer cancel()
	caps, version, err = c.Capabilities(ctx)
	if errors.Is(err, ksmclient.ErrUnauthorized) {
		return caps, "", &reachError{err: err, reason: kcmv1.StateManagementProviderUnauthorizedReason}
	}
	return caps, version, err
}

func (r *Reconciler) caBundle(ctx context.Context, ref *kcmv1.AdapterCABundleKeySelector) ([]byte, error) {
	secret := new(corev1.Secret)
	key := client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}
	if err := r.Get(ctx, key, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, &reachError{err: fmt.Errorf("the caBundle Secret %s does not exist", key), reason: kcmv1.StateManagementProviderCABundleNotFoundReason}
		}
		return nil, fmt.Errorf("get the caBundle Secret %s: %w", key, err)
	}
	ca, ok := secret.Data[ref.Key]
	if !ok {
		return nil, &reachError{err: fmt.Errorf("the caBundle Secret %s has no key %q", key, ref.Key), reason: kcmv1.StateManagementProviderCABundleNotFoundReason}
	}
	return ca, nil
}

// providersForSecret maps a Secret to the providers that use it as caBundle,
// so that a CA rotation gives a new client without a restart of kcm.
func (r *Reconciler) providersForSecret(ctx context.Context, o client.Object) []ctrl.Request {
	list := new(kcmv1.StateManagementProviderList)
	if err := r.List(ctx, list, client.MatchingFields{
		kcmv1.StateManagementProviderCABundleIndexKey: o.GetNamespace() + "/" + o.GetName(),
	}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "failed to list StateManagementProviders for the Secret", "secret", client.ObjectKeyFromObject(o))
		return nil
	}
	requests := make([]ctrl.Request, 0, len(list.Items))
	for _, smp := range list.Items {
		requests = append(requests, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&smp)})
	}
	return requests
}

// adapterClients keeps one client for each provider. The key covers the
// endpoint, the audience and the CA, so that a change of one of them gives a
// new client.
type adapterClients struct {
	byName map[string]cachedClient
	mu     sync.Mutex
}

type cachedClient struct {
	client *ksmclient.Client
	key    [sha256.Size]byte
}

func newAdapterClients() *adapterClients {
	return &adapterClients{byName: make(map[string]cachedClient)}
}

func (c *adapterClients) get(name string, cfg ksmclient.Config) (*ksmclient.Client, error) {
	h := sha256.New()
	for _, part := range [][]byte{[]byte(cfg.Endpoint), []byte(cfg.Audience), cfg.CABundle} {
		_, _ = h.Write(part)
		_, _ = h.Write([]byte{0})
	}
	var key [sha256.Size]byte
	copy(key[:], h.Sum(nil))

	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.byName[name]; ok && cached.key == key {
		return cached.client, nil
	}
	adapter, err := ksmclient.New(cfg)
	if err != nil {
		return nil, err
	}
	c.byName[name] = cachedClient{client: adapter, key: key}
	return adapter, nil
}

func (c *adapterClients) forget(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.byName, name)
}

func setCondition(smp *kcmv1.StateManagementProvider, condType string, status metav1.ConditionStatus, reason, message string, now time.Time) {
	condition, _ := findCondition(smp, condType)
	updateCondition(smp, condition, status, reason, message, now)
}

func removeConditions(smp *kcmv1.StateManagementProvider, types []string) {
	for _, t := range types {
		apimeta.RemoveStatusCondition(&smp.Status.Conditions, t)
	}
}

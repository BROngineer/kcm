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
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/Masterminds/semver/v3"
	"github.com/k0rdent/ksm-provider-api/api/capabilities"
	"github.com/k0rdent/ksm-provider-api/api/provider"
)

var (
	ErrIncompatibleVersion = errors.New("the adapter implements an incompatible version of the contract")
	ErrMissingFeatures     = errors.New("the adapter does not support the baseline features")
)

var specVersion = sync.OnceValues(func() (string, error) {
	spec, err := provider.GetSpec()
	if err != nil {
		return "", fmt.Errorf("load the provider API spec: %w", err)
	}
	return spec.Info.Version, nil
})

// Version returns the version of the contract that kcm implements.
func Version() (string, error) {
	return specVersion()
}

// CheckCompatible accepts an adapter with the same MAJOR.MINOR version of the
// contract and all baseline features.
func CheckCompatible(apiVersion string, features []string) error {
	own, err := Version()
	if err != nil {
		return err
	}
	ownVersion, err := parseVersion(own)
	if err != nil {
		return fmt.Errorf("parse the version of kcm %q: %w", own, err)
	}
	adapterVersion, err := parseVersion(apiVersion)
	if err != nil {
		return fmt.Errorf("%w: %q is not a version: %w", ErrIncompatibleVersion, apiVersion, err)
	}
	if adapterVersion.Major() != ownVersion.Major() || adapterVersion.Minor() != ownVersion.Minor() {
		return fmt.Errorf("%w: the adapter has %s, kcm has %s", ErrIncompatibleVersion, apiVersion, own)
	}

	var missing []string
	for _, f := range capabilities.Baseline {
		if !slices.Contains(features, f) {
			missing = append(missing, f)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %v", ErrMissingFeatures, missing)
	}
	return nil
}

func parseVersion(v string) (*semver.Version, error) {
	return semver.StrictNewVersion(v)
}

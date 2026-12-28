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

	"github.com/k0rdent/ksm-provider-api/api/capabilities"
	"github.com/stretchr/testify/require"
)

func TestCheckCompatible(t *testing.T) {
	t.Parallel()

	version, err := Version()
	require.NoError(t, err)
	require.NotEmpty(t, version)
	withExtra := append([]string{"service.type.Helm"}, capabilities.Baseline...)

	cases := map[string]struct {
		apiVersion string
		features   []string
		wantErr    error
	}{
		"same version":         {apiVersion: version, features: capabilities.Baseline},
		"other patch":          {apiVersion: bumpPatch(t, version), features: withExtra},
		"other minor":          {apiVersion: bumpMinor(t, version), features: capabilities.Baseline, wantErr: ErrIncompatibleVersion},
		"not a version":        {apiVersion: "latest", features: capabilities.Baseline, wantErr: ErrIncompatibleVersion},
		"no version":           {apiVersion: "", features: capabilities.Baseline, wantErr: ErrIncompatibleVersion},
		"baseline not covered": {apiVersion: version, features: capabilities.Baseline[1:], wantErr: ErrMissingFeatures},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := CheckCompatible(tc.apiVersion, tc.features)
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func bumpPatch(t *testing.T, v string) string {
	t.Helper()
	s, err := parseVersion(v)
	require.NoError(t, err)
	return s.IncPatch().String()
}

func bumpMinor(t *testing.T, v string) string {
	t.Helper()
	s, err := parseVersion(v)
	require.NoError(t, err)
	return s.IncMinor().String()
}

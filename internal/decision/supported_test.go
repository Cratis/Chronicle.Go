// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package decision

import "testing"

func TestSupportedRequiresDecisionMinimum(t *testing.T) {
	const minimum = "19.254.0"
	for _, tc := range []struct {
		name, version, protocol string
		supported               bool
	}{
		{"minimum", minimum, minimum, true},
		{"development", minimum + "-development", minimum, true},
		{"later patch", "19.254.1", minimum, true},
		{"later patch pre-release", "19.254.1-rc.1", minimum, true},
		{"pinned kernel", "19.268.1", "19.268.1", true},
		{"later server on minimum protocol", "19.268.1", minimum, true},
		{"later protocol on minimum server", minimum, "19.268.1", true},
		{"older server", "19.253.9", minimum, false},
		{"older protocol", minimum, "19.253.9", false},
		{"previously pinned line", "19.245.0-development", "19.245.0", false},
		{"minimum pre-release", minimum + "-rc.1", minimum, false},
		{"new major server", "20.0.0", minimum, false},
		{"new major protocol", minimum, "20.0.0", false},
		{"unknown server", "", minimum, false},
		{"unknown protocol", minimum, "", false},
		{"unstamped", "1.0.0", "1.0.0", false},
		{"two components", "19.254", minimum, false},
		{"malformed protocol", minimum, "19.261.2-dev..1", false},
		{"build metadata", minimum + "+abc", minimum, false},
		{"leading zero", "0" + minimum, minimum, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Supported(tc.version, tc.protocol); got != tc.supported {
				t.Fatalf("Supported(%q, %q) = %v, want %v", tc.version, tc.protocol, got, tc.supported)
			}
		})
	}
}

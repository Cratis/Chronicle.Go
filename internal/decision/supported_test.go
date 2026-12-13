// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package decision

import (
	"fmt"
	"testing"

	"github.com/cratis/chronicle.go/contracts"
	"github.com/cratis/chronicle.go/internal/kernelcapability"
)

// TestSupportedAdmitsOnlyThePinnedReleaseLine derives every version from the
// contracts pin, so a contracts bump keeps the same rule under test.
func TestSupportedAdmitsOnlyThePinnedReleaseLine(t *testing.T) {
	pin, ok := kernelcapability.ParseRelease(contracts.ProtocolVersion)
	if !ok || pin.Prerelease || pin.Minor == 0 {
		t.Fatalf("contracts pin %q is not a usable release", contracts.ProtocolVersion)
	}
	at := func(major, minor, patch int, suffix string) string {
		return fmt.Sprintf("%d.%d.%d%s", major, minor, patch, suffix)
	}
	pinned := contracts.ProtocolVersion
	patchNewer := at(pin.Major, pin.Minor, pin.Patch+1, "")
	olderMinor := at(pin.Major, pin.Minor-1, pin.Patch+5, "")
	for _, tc := range []struct {
		name, version, protocol string
		supported               bool
	}{
		{"same", pinned, pinned, true},
		{"same development", pinned + "-development", pinned, true},
		{"patch newer", patchNewer, patchNewer, true},
		{"patch newer development", patchNewer + "-development", patchNewer, true},
		{"patch newer pre-release", at(pin.Major, pin.Minor, pin.Patch+1, "-rc.1"), patchNewer, true},
		{"patch newer server on pinned protocol", patchNewer, pinned, true},
		{"older minor", olderMinor, olderMinor, false},
		{"older minor development", olderMinor + "-development", olderMinor, false},
		{"older protocol", pinned, olderMinor, false},
		{"pinned pre-release", pinned + "-rc.1", pinned, false},
		{"minor newer", at(pin.Major, pin.Minor+1, 0, ""), at(pin.Major, pin.Minor+1, 0, ""), false},
		{"minor newer development", at(pin.Major, pin.Minor+1, 0, "-development"), at(pin.Major, pin.Minor+1, 0, ""), false},
		{"protocol minor newer", patchNewer, at(pin.Major, pin.Minor+1, 0, ""), false},
		{"major newer", at(pin.Major+1, pin.Minor, pin.Patch, ""), at(pin.Major+1, pin.Minor, pin.Patch, ""), false},
		{"protocol major newer", pinned, at(pin.Major+1, pin.Minor, pin.Patch, ""), false},
		{"unknown server", "", pinned, false},
		{"unknown protocol", pinned, "", false},
		{"unstamped", "1.0.0", "1.0.0", false},
		{"two components", fmt.Sprintf("%d.%d", pin.Major, pin.Minor), pinned, false},
		{"build metadata", pinned + "+abc", pinned, false},
		{"leading zero", "0" + pinned, pinned, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Supported(tc.version, tc.protocol); got != tc.supported {
				t.Fatalf("Supported(%q, %q) = %v, want %v", tc.version, tc.protocol, got, tc.supported)
			}
		})
	}
}

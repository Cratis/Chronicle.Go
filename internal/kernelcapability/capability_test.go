// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package kernelcapability

import (
	"context"
	"errors"
	"testing"

	"github.com/cratis/chronicle.go/internal/faults"
)

func TestScheduledAppendsNeedChronicle19_244(t *testing.T) {
	for version, want := range map[string]bool{
		"": false, "test-kernel": false, "19.243.2": false, "19.244.0-rc.1": false,
		"19.244.0": true, "19.244.0-development": true, "19.245.0": true, "20.0.0": true,
	} {
		if got := FromVersion(version).ScheduledAppends; got != want {
			t.Errorf("FromVersion(%q).ScheduledAppends = %v, want %v", version, got, want)
		}
	}
	err := Precheck(t.Context(), struct{}{}, NeedScheduledAppends)
	if !errors.Is(err, faults.ErrUnsupported) || err.Error() != "chronicle: unsupported capability: scheduled appends requires Chronicle 19.244.0 or later" {
		t.Fatalf("refusal = %v", err)
	}
}

func TestAppendWithSchedulesNeedChronicle19_245(t *testing.T) {
	for version, want := range map[string]bool{
		"": false, "test-kernel": false, "19.244.0": false, "19.244.2": false, "19.245.0-rc.1": false,
		"19.245.0": true, "19.245.0-development": true, "19.246.0": true, "20.0.0": true,
	} {
		if got := FromVersion(version).AppendWithSchedules; got != want {
			t.Errorf("FromVersion(%q).AppendWithSchedules = %v, want %v", version, got, want)
		}
	}
	err := Precheck(t.Context(), struct{}{}, NeedAppendWithSchedules)
	if !errors.Is(err, faults.ErrUnsupported) || err.Error() != "chronicle: unsupported capability: scheduled appends committed with an append requires Chronicle 19.245.0 or later" {
		t.Fatalf("refusal = %v", err)
	}
}

func TestProtectedWatchNeedsChronicle19_182(t *testing.T) {
	for version, want := range map[string]bool{
		"": false, "test-kernel": false, "19.181.3": false, "19.182.0-rc.1": false,
		"19.182.0": true, "19.182.0-development": true, "19.245.0": true, "20.0.0": true,
		"19.245.0-development": true, "19.182.1-": false, "19.245.0-dev..1": false, "19.245.0-dev+1": false,
		"19.245.0-.development": false, "20.0.0-development.": false, "19.182.1-rc.01": false,
	} {
		if got := FromVersion(version).ProtectedWatch; got != want {
			t.Errorf("FromVersion(%q).ProtectedWatch = %v, want %v", version, got, want)
		}
	}
	err := Precheck(t.Context(), struct{}{}, NeedProtectedWatch)
	if !errors.Is(err, faults.ErrUnsupported) || err.Error() != "chronicle: unsupported capability: classified projection watch on a kept-alive connection requires Chronicle 19.182.0 or later" {
		t.Fatalf("refusal = %v", err)
	}
}

func TestCapabilitiesFollowFixReleases(t *testing.T) {
	for _, tc := range []struct {
		version             string
		mixedAll, protected bool
	}{
		{"", false, false},
		{"test-kernel", false, false},
		{"19.32", false, false},
		{"19.32.x", false, false},
		{"019.32.3", false, false},
		{"19.31.9", false, false},
		{"19.32.0", false, false},
		{"19.32.1-rc.1", false, false},
		{"19.32.1", true, false},
		{"19.32.1-development", true, false},
		{"19.32.2-rc.1", true, false},
		{"19.32.2", true, true},
		{"19.32.2-development", true, true},
		{"19.32.3-development", true, true},
		{"19.33.0-rc.1", true, true},
		{"20.0.0", true, true},
	} {
		got := FromVersion(tc.version)
		if got.MixedAllReplay != tc.mixedAll || got.ProtectedRelease != tc.protected {
			t.Errorf("FromVersion(%q) = %+v", tc.version, got)
		}
	}
}

type provider Capabilities

func (p provider) KernelCapabilities(context.Context) (Capabilities, error) {
	return Capabilities(p), nil
}

func TestUnreportedCapabilitiesAreAbsent(t *testing.T) {
	if got, err := Of(t.Context(), struct{}{}); err != nil || got != (Capabilities{}) {
		t.Fatalf("connection without a provider: %+v %v", got, err)
	}
	if got, err := Of(t.Context(), provider{ProtectedRelease: true}); err != nil || !got.ProtectedRelease {
		t.Fatalf("provider: %+v %v", got, err)
	}
	err := Precheck(t.Context(), struct{}{}, NeedProtectedRevision)
	if !errors.Is(err, faults.ErrUnsupported) || err.Error() != "chronicle: unsupported capability: protected revision requires Chronicle 19.32.2 or later" {
		t.Fatalf("refusal = %v", err)
	}
	if err := Precheck(t.Context(), provider{ProtectedRelease: true}, NeedProtectedRevision); err != nil {
		t.Fatal(err)
	}
	if err := Precheck(t.Context(), provider{ProtectedRelease: true}, NeedMixedAllReplay); err == nil || err.Error() != "chronicle: unsupported capability: mixed all-event projection replay requires Chronicle 19.32.1 or later" {
		t.Fatalf("mixed refusal = %v", err)
	}
}

func TestTrackedNeedsAreCheckedAgainstTheDispatchingKernel(t *testing.T) {
	if Add(t.Context(), NeedMixedAllReplay) {
		t.Fatal("untracked context accepted a need")
	}
	if Check(t.Context(), Capabilities{}) != nil {
		t.Fatal("untracked context refused")
	}
	parent := With(t.Context(), NeedMixedAllReplay)
	child := Track(parent)
	if !Add(child, NeedProtectedProjectionRead) {
		t.Fatal("tracked context refused a need")
	}
	mixedOnly := Capabilities{MixedAllReplay: true}
	if err := Check(parent, mixedOnly); err != nil {
		t.Fatal("child need leaked into parent", err)
	}
	if err := Check(child, mixedOnly); !errors.Is(err, faults.ErrUnsupported) {
		t.Fatal("child need not checked", err)
	}
	if err := Check(child, Capabilities{}); err == nil || err.Error() != NeedMixedAllReplay.Refusal().Error() {
		t.Fatal("inherited need not checked first", err)
	}
	if err := Check(child, Capabilities{MixedAllReplay: true, ProtectedRelease: true}); err != nil {
		t.Fatal(err)
	}
}

func TestWithoutDropsTrackedNeedsForSharedWork(t *testing.T) {
	gated := With(context.Background(), NeedProtectedRevision)
	shared := Without(gated)
	if err := Check(shared, Capabilities{}); err != nil {
		t.Fatal("shared work inherited a tracked need:", err)
	}
	if Add(shared, NeedMixedAllReplay) {
		t.Fatal("untracked shared context accepted a need")
	}
	if err := Check(gated, Capabilities{}); !errors.Is(err, faults.ErrUnsupported) {
		t.Fatal("Without changed the gated context", err)
	}
	// Stages that need a fix still track it on top of the detached context.
	if err := Check(With(shared, NeedMixedAllReplay), Capabilities{}); !errors.Is(err, faults.ErrUnsupported) {
		t.Fatal("re-tracked need not checked", err)
	}
	if plain := context.Background(); Without(plain) != plain {
		t.Fatal("untracked context replaced")
	}
}

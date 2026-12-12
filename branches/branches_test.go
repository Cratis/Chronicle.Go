// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package branches_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	chronicle "github.com/cratis/chronicle.go"
	"github.com/cratis/chronicle.go/branches"
)

func TestRehearsalNamesFollowTheSharedRules(t *testing.T) {
	for _, tc := range []struct {
		name  branches.RehearsalName
		valid bool
	}{
		{"Staging", true},
		{"s", true},
		{"Partner-Test-2", true},
		{branches.RehearsalName("A" + strings.Repeat("b", 31)), true},
		{branches.RehearsalName("A" + strings.Repeat("b", 32)), false},
		{"", false},
		{"2nd", false},
		{"-staging", false},
		{"staging_1", false},
		{"staging.1", false},
		{"Production", false},
		{"production", false},
		{"MAIN", false},
	} {
		t.Run(string(tc.name), func(t *testing.T) {
			if tc.name.IsValid() != tc.valid {
				t.Fatalf("IsValid() = %v", !tc.valid)
			}
			err := tc.name.Validate()
			if tc.valid != (err == nil) {
				t.Fatalf("Validate() = %v", err)
			}
			if err != nil && (!errors.Is(err, branches.ErrInvalidRehearsalName) || !errors.Is(err, chronicle.ErrInvalidConfiguration)) {
				t.Fatalf("Validate() = %v", err)
			}
		})
	}
}

func TestRehearsalNamesAreEqualIgnoringCase(t *testing.T) {
	if !branches.RehearsalName("Staging").Equal("staging") || branches.RehearsalName("Staging").Equal("Stage") {
		t.Fatal("rehearsal names compare ignoring case only")
	}
}

func TestLeasesRequireAPositiveDurationAndGracePeriod(t *testing.T) {
	for _, lease := range []branches.Lease{{}, {Duration: time.Hour}, {GracePeriod: time.Hour}, {Duration: -time.Hour, GracePeriod: time.Hour}} {
		if err := lease.Validate(); !errors.Is(err, branches.ErrInvalidLease) || !errors.Is(err, chronicle.ErrInvalidConfiguration) {
			t.Fatalf("%+v: %v", lease, err)
		}
	}
	if err := (branches.Lease{Duration: time.Hour, GracePeriod: time.Minute}).Validate(); err != nil {
		t.Fatal(err)
	}
}

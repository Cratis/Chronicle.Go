// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

// Package branches names rehearsals and branches of an event store namespace.
//
// A rehearsal is a long-lived stage inside the production deployment, declared by
// the application and addressed by its RehearsalName. A branch is a temporary fork
// of the event sequences of a namespace, or of a rehearsal, that the application
// starts at runtime with a Name, an ID and a required Lease. Event contexts carry
// the rehearsal and branch an event was appended in; an empty RehearsalName and a
// nil Reference mean production.
//
// The values here hold no connection. Start, renew, discard and merge branches and
// open their event stores through the event store's Branches service in the root
// chronicle package.
package branches

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/cratis/chronicle.go/internal/faults"
	"github.com/google/uuid"
)

// RehearsalNamePattern is the shape a rehearsal name must have.
const RehearsalNamePattern = "^[A-Za-z][A-Za-z0-9-]{0,31}$"

var rehearsalNameExpression = regexp.MustCompile(RehearsalNamePattern)

// reservedRehearsalNames can never be used as a rehearsal name, in any casing.
var reservedRehearsalNames = [...]string{"Production", "Main"}

var (
	// ErrInvalidRehearsalName means a rehearsal name breaks RehearsalNamePattern or
	// is reserved. It wraps chronicle.ErrInvalidConfiguration.
	ErrInvalidRehearsalName = fmt.Errorf("%w: invalid rehearsal name", faults.ErrInvalidConfiguration)
	// ErrInvalidLease means a branch lease has a duration or grace period that is
	// not positive. It wraps chronicle.ErrInvalidConfiguration.
	ErrInvalidLease = fmt.Errorf("%w: invalid branch lease", faults.ErrInvalidConfiguration)
	// ErrNotFound means the kernel has no branch with the requested name and id.
	ErrNotFound = errors.New("chronicle: branch not found")
)

// RehearsalName identifies a rehearsal. The empty name means production; it is
// not a valid rehearsal name to register or address.
type RehearsalName string

// IsValid reports whether the name matches RehearsalNamePattern and is not
// "Production" or "Main", compared ignoring case.
func (n RehearsalName) IsValid() bool {
	if !rehearsalNameExpression.MatchString(string(n)) {
		return false
	}
	for _, reserved := range reservedRehearsalNames {
		if strings.EqualFold(reserved, string(n)) {
			return false
		}
	}
	return true
}

// Validate returns an error wrapping ErrInvalidRehearsalName when IsValid is false.
func (n RehearsalName) Validate() error {
	if n.IsValid() {
		return nil
	}
	return fmt.Errorf("%w: %q", ErrInvalidRehearsalName, string(n))
}

// Equal reports whether two rehearsal names address the same rehearsal. Rehearsal
// names are unique ignoring case.
func (n RehearsalName) Equal(other RehearsalName) bool {
	return strings.EqualFold(string(n), string(other))
}

// Name classifies branches of the same kind, for example "Simulation". Reactors
// opt in to running in branches by name.
type Name string

// ID identifies one branch among those with the same Name. The application
// supplies it.
type ID string

// IDFromUUID uses the canonical lowercase form of a UUID as the branch ID, the
// same form the .NET client uses for a Guid.
func IDFromUUID(id uuid.UUID) ID { return ID(id.String()) }

// Reference identifies a branch by its name and the id the application supplied.
type Reference struct {
	// Name is the branch's classifier.
	Name Name
	// ID identifies the branch among those with the name.
	ID ID
}

// Lease is how long a branch lives without activity, and how long it stays
// renewable or mergeable after it expires. Both are required; there is no
// default and no upper limit. Appends and explicit renewals extend the lease.
type Lease struct {
	// Duration is how long the branch stays active after its last renewal.
	Duration time.Duration
	// GracePeriod is how long an expired branch can still be renewed or merged
	// before its data is purged.
	GracePeriod time.Duration
}

// Validate returns an error wrapping ErrInvalidLease when the duration or the
// grace period is not positive.
func (l Lease) Validate() error {
	if l.Duration <= 0 || l.GracePeriod <= 0 {
		return fmt.Errorf("%w: duration %s, grace period %s", ErrInvalidLease, l.Duration, l.GracePeriod)
	}
	return nil
}

// Status is where a branch is in its lifetime. Values match the kernel contract.
type Status int32

const (
	// Active means the branch is in use and its lease is not close to running out.
	Active Status = iota
	// Expiring means the lease is close to running out; the branch is still writable.
	Expiring
	// Expired means the lease ran out. The branch is read-only and can still be
	// renewed or merged until the grace period ends.
	Expired
	// Merged means the branch was merged into its origin and has ended.
	Merged
	// Discarded means the branch was discarded on purpose and has ended.
	Discarded
	// Purged means the grace period after expiry ran out and the data was removed.
	Purged
)

var statusNames = [...]string{"Active", "Expiring", "Expired", "Merged", "Discarded", "Purged"}

// String returns the status name, or Status(n) for a value this client does not know.
func (s Status) String() string {
	if s >= 0 && int(s) < len(statusNames) {
		return statusNames[s]
	}
	return fmt.Sprintf("Status(%d)", int32(s))
}

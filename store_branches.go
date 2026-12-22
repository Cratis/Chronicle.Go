// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chronicle

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/cratis/chronicle.go/branches"
	contracts "github.com/cratis/chronicle.go/contracts/branches"
	"github.com/cratis/chronicle.go/events"
	"github.com/cratis/chronicle.go/internal/wire"
	"github.com/cratis/chronicle.go/reactors"
)

// mainOrigin is the origin the kernel expects for a branch of production.
const mainOrigin = "Main"

// branchSeparator joins a namespace with the suffix of a rehearsal or branch.
const branchSeparator = "~"

// Branches manages the rehearsals and branches of one store namespace. Handles
// are concurrency-safe and hold no resources of their own.
type Branches struct{ store *EventStore }

// Branches returns the rehearsals and branches of this handle's namespace.
func (s *EventStore) Branches() *Branches { return &Branches{store: s} }

// RegisterRehearsal declares a rehearsal of this namespace to the kernel, with
// whether it may later be merged into production. Registering is idempotent; the
// application normally registers every rehearsal it declares at startup. The
// name must satisfy branches.RehearsalName.Validate.
func (b *Branches) RegisterRehearsal(ctx context.Context, rehearsal branches.RehearsalName, allowMerge bool) error {
	if err := rehearsal.Validate(); err != nil {
		return err
	}
	result, err := b.client().RegisterRehearsal(ctx, &contracts.RegisterRehearsalRequest{EventStore: string(b.store.name), Namespace: string(b.store.namespace), Rehearsal: string(rehearsal), AllowMerge: allowMerge})
	if err != nil {
		return err
	}
	return wire.CheckEnvelope(result)
}

// Start starts a branch of production: a snapshot of every event sequence of the
// namespace at this point, that the application can work in and later merge or
// discard. The lease is required. Tags are optional and help finding the branch.
func (b *Branches) Start(ctx context.Context, name branches.Name, id branches.ID, lease branches.Lease, tags ...string) (*Branch, error) {
	return b.start(ctx, name, id, mainOrigin, lease, tags)
}

// StartFromRehearsal starts a branch of a rehearsal instead of production. It
// mirrors the .NET Start overload that takes a RehearsalName.
func (b *Branches) StartFromRehearsal(ctx context.Context, rehearsal branches.RehearsalName, name branches.Name, id branches.ID, lease branches.Lease, tags ...string) (*Branch, error) {
	if err := rehearsal.Validate(); err != nil {
		return nil, err
	}
	return b.start(ctx, name, id, string(rehearsal), lease, tags)
}

// Get returns the branch with the name and id. The boolean is false when the
// kernel knows no such branch.
func (b *Branches) Get(ctx context.Context, name branches.Name, id branches.ID) (*Branch, bool, error) {
	if err := validReference(name, id); err != nil {
		return nil, false, err
	}
	result, err := b.client().GetBranch(ctx, &contracts.GetBranchRequest{EventStore: string(b.store.name), Namespace: string(b.store.namespace), Name: string(name), Id: string(id)})
	if err != nil {
		return nil, false, err
	}
	if err = wire.CheckEnvelope(result); err != nil {
		return nil, false, err
	}
	if result.Data == nil {
		return nil, false, nil
	}
	branch, err := b.branch(result.Data)
	return branch, err == nil, err
}

// ListOpen returns the branches with the name that have not ended. Rehearsals
// are not branches and are never listed. It mirrors .NET's GetOpen.
func (b *Branches) ListOpen(ctx context.Context, name branches.Name) ([]*Branch, error) {
	if strings.TrimSpace(string(name)) == "" {
		return nil, fmt.Errorf("%w: branch name must be nonblank", ErrInvalidConfiguration)
	}
	result, err := b.client().GetOpenBranches(ctx, &contracts.GetOpenBranchesRequest{EventStore: string(b.store.name), Namespace: string(b.store.namespace), Name: string(name)})
	if err != nil {
		return nil, err
	}
	if err = wire.CheckEnvelope(result); err != nil {
		return nil, err
	}
	open := make([]*Branch, 0, len(result.Data))
	for _, information := range result.Data {
		if information == nil {
			return nil, ErrProtocol
		}
		if information.Kind != contracts.BranchKind_Branch {
			continue
		}
		branch, err := b.branch(information)
		if err != nil {
			return nil, err
		}
		open = append(open, branch)
	}
	return open, nil
}

// ForRehearsal opens the event store as seen from within a rehearsal of this
// namespace. Appends go to the rehearsal; read models read the rehearsal over
// production. The returned handle inherits this handle's registration mode:
// reactors run in a rehearsal like they run in production, except that a
// restricted mode runs no observers. The handle is cached by the client like any
// other event store.
func (b *Branches) ForRehearsal(ctx context.Context, rehearsal branches.RehearsalName) (*EventStore, error) {
	if err := rehearsal.Validate(); err != nil {
		return nil, err
	}
	scoped := b.store.namespace + Namespace(branchSeparator+strings.ToLower(string(rehearsal)))
	return b.store.client.EventStore(ctx, b.store.name, WithNamespace(scoped), WithStoreRegistrationMode(b.store.mode))
}

// MergeRehearsal appends the rehearsal's events to production, or only those at
// the given sequence numbers, and deletes the rehearsal. The rehearsal must have
// been registered with allowMerge. Since the application declares it, the next
// use of the rehearsal recreates it fresh and empty.
func (b *Branches) MergeRehearsal(ctx context.Context, rehearsal branches.RehearsalName, sequenceNumbers ...events.SequenceNumber) error {
	if err := rehearsal.Validate(); err != nil {
		return err
	}
	result, err := b.client().MergeRehearsal(ctx, &contracts.MergeRehearsalRequest{EventStore: string(b.store.name), Namespace: string(b.store.namespace), Rehearsal: string(rehearsal), SequenceNumbers: wireSequenceNumbers(sequenceNumbers)})
	if err != nil {
		return err
	}
	return wire.CheckEnvelope(result)
}

func (b *Branches) client() contracts.BranchesClient {
	return contracts.NewBranchesClient(b.store.client.transport)
}

func (b *Branches) start(ctx context.Context, name branches.Name, id branches.ID, origin string, lease branches.Lease, tags []string) (*Branch, error) {
	if err := validReference(name, id); err != nil {
		return nil, err
	}
	if err := lease.Validate(); err != nil {
		return nil, err
	}
	result, err := b.client().StartBranch(ctx, &contracts.StartBranchRequest{EventStore: string(b.store.name), Namespace: string(b.store.namespace), Name: string(name), Id: string(id), Origin: origin,
		Tags: slices.Clone(tags), LeaseDuration: wire.TimeSpan(lease.Duration), GracePeriod: wire.TimeSpan(lease.GracePeriod)})
	if err != nil {
		return nil, err
	}
	if err = wire.CheckEnvelope(result); err != nil {
		return nil, err
	}
	return b.required(ctx, name, id)
}

func (b *Branches) renew(ctx context.Context, name branches.Name, id branches.ID) (*Branch, error) {
	result, err := b.client().RenewBranch(ctx, &contracts.RenewBranchRequest{EventStore: string(b.store.name), Namespace: string(b.store.namespace), Name: string(name), Id: string(id)})
	if err != nil {
		return nil, err
	}
	if err = wire.CheckEnvelope(result); err != nil {
		return nil, err
	}
	return b.required(ctx, name, id)
}

func (b *Branches) discard(ctx context.Context, name branches.Name, id branches.ID) (*Branch, error) {
	result, err := b.client().DiscardBranch(ctx, &contracts.DiscardBranchRequest{EventStore: string(b.store.name), Namespace: string(b.store.namespace), Name: string(name), Id: string(id)})
	if err != nil {
		return nil, err
	}
	if err = wire.CheckEnvelope(result); err != nil {
		return nil, err
	}
	return b.required(ctx, name, id)
}

func (b *Branches) merge(ctx context.Context, name branches.Name, id branches.ID, sequenceNumbers []events.SequenceNumber) (*Branch, error) {
	result, err := b.client().MergeBranch(ctx, &contracts.MergeBranchRequest{EventStore: string(b.store.name), Namespace: string(b.store.namespace), Name: string(name), Id: string(id), SequenceNumbers: wireSequenceNumbers(sequenceNumbers)})
	if err != nil {
		return nil, err
	}
	if err = wire.CheckEnvelope(result); err != nil {
		return nil, err
	}
	return b.required(ctx, name, id)
}

// required reads the branch back after a command, as .NET does, so the caller
// sees its new status and lease.
func (b *Branches) required(ctx context.Context, name branches.Name, id branches.ID) (*Branch, error) {
	branch, found, err := b.Get(ctx, name, id)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("%w: %s/%s", branches.ErrNotFound, name, id)
	}
	return branch, nil
}

func (b *Branches) branch(information *contracts.BranchInformationResponse) (*Branch, error) {
	duration, err := wire.Duration(information.LeaseDuration)
	if err != nil {
		return nil, err
	}
	gracePeriod, err := wire.Duration(information.GracePeriod)
	if err != nil {
		return nil, err
	}
	started, err := branchTime(information.Started)
	if err != nil {
		return nil, err
	}
	leaseExpires, err := branchTime(information.LeaseExpires)
	if err != nil {
		return nil, err
	}
	if information.Name == "" || strings.TrimSpace(information.Namespace) == "" {
		return nil, fmt.Errorf("%w: branch without name or namespace", ErrProtocol)
	}
	return &Branch{
		owner:        b,
		name:         branches.Name(information.Name),
		id:           branches.ID(information.Id),
		origin:       information.Origin,
		forkPoint:    events.SequenceNumber(information.ForkPoint),
		tags:         slices.Clone(information.Tags),
		lease:        branches.Lease{Duration: duration, GracePeriod: gracePeriod},
		status:       branches.Status(information.Status),
		started:      started,
		leaseExpires: leaseExpires,
		namespace:    Namespace(information.Namespace),
	}, nil
}

// Branch is a snapshot of a branch the kernel reported, with the operations
// that change it. Renew, Discard and Merge return a new snapshot; this one does
// not change. It is safe for concurrent use.
type Branch struct {
	owner        *Branches
	name         branches.Name
	id           branches.ID
	origin       string
	forkPoint    events.SequenceNumber
	tags         []string
	lease        branches.Lease
	status       branches.Status
	started      time.Time
	leaseExpires time.Time
	namespace    Namespace
}

// Name returns the branch's classifier.
func (b *Branch) Name() branches.Name { return b.name }

// ID returns the identifier the application supplied.
func (b *Branch) ID() branches.ID { return b.id }

// Reference returns the branch's name and id, as event contexts carry them.
func (b *Branch) Reference() branches.Reference {
	return branches.Reference{Name: b.name, ID: b.id}
}

// Origin returns what the branch was started from: "Main" for production, or the
// name of a rehearsal.
func (b *Branch) Origin() string { return b.origin }

// ForkPoint returns the origin's sequence number the branch was started at.
func (b *Branch) ForkPoint() events.SequenceNumber { return b.forkPoint }

// Tags returns a copy of the tags the branch was started with.
func (b *Branch) Tags() []string { return slices.Clone(b.tags) }

// Lease returns the branch's lease.
func (b *Branch) Lease() branches.Lease { return b.lease }

// Status returns where the branch was in its lifetime when this snapshot was read.
func (b *Branch) Status() branches.Status { return b.status }

// Started returns when the branch was started.
func (b *Branch) Started() time.Time { return b.started }

// LeaseExpires returns when the lease runs out unless it is renewed.
func (b *Branch) LeaseExpires() time.Time { return b.leaseExpires }

// Namespace returns the namespace the kernel addresses the branch as.
func (b *Branch) Namespace() Namespace { return b.namespace }

// Renew extends the lease from now, including during the grace period of an
// expired branch, and returns the renewed branch.
func (b *Branch) Renew(ctx context.Context) (*Branch, error) {
	return b.owner.renew(ctx, b.name, b.id)
}

// Discard ends the branch without merging it and returns the discarded branch.
func (b *Branch) Discard(ctx context.Context) (*Branch, error) {
	return b.owner.discard(ctx, b.name, b.id)
}

// Merge appends the branch's events to its origin, or only those at the given
// sequence numbers, and ends the branch. Merging is append-only; the kernel
// rejects conflicts. It returns the merged branch.
func (b *Branch) Merge(ctx context.Context, sequenceNumbers ...events.SequenceNumber) (*Branch, error) {
	return b.owner.merge(ctx, b.name, b.id, sequenceNumbers)
}

// EventStore opens the event store as seen from within the branch. Appends go to
// the branch; read models read the branch over its origin. The returned handle
// inherits the registration mode of the handle the branch came from. Only
// reactors that opted in with reactors.RunsInBranch for the branch's name run in
// it, and a restricted mode runs no observers. The handle is cached by the
// client like any other event store.
func (b *Branch) EventStore(ctx context.Context) (*EventStore, error) {
	store := b.owner.store
	client := store.client
	client.mu.Lock()
	if client.branchNames == nil {
		client.branchNames = make(map[storeKey]branches.Name)
	}
	key := storeKey{name: store.name, namespace: b.namespace}
	if _, known := client.branchNames[key]; !known {
		client.branchNames[key] = b.name
	}
	client.mu.Unlock()
	return client.EventStore(ctx, store.name, WithNamespace(b.namespace), WithStoreRegistrationMode(store.mode))
}

// isScopedNamespace reports whether the kernel addresses the namespace as a
// rehearsal or branch of another: {namespace}~{rehearsal} or
// {namespace}~{origin}~{branch}.
func isScopedNamespace(namespace Namespace) bool {
	return strings.Contains(string(namespace), branchSeparator)
}

// isBranchNamespace reports whether the kernel addresses the namespace as a
// branch: {namespace}~{origin}~{branch}.
func isBranchNamespace(namespace Namespace) bool {
	return len(strings.Split(string(namespace), branchSeparator)) == 3
}

// admittedReactors keeps every reactor outside branches. In a branch it keeps
// only the reactors that opted in for the branch's name; a branch namespace not
// opened through its handle has no name and admits none.
func admittedReactors(plans []*reactors.Plan, namespace Namespace, branch branches.Name) []*reactors.Plan {
	if !isBranchNamespace(namespace) {
		return plans
	}
	admitted := []*reactors.Plan{}
	for _, plan := range plans {
		if branch != "" && plan.RunsInBranch(branch) {
			admitted = append(admitted, plan)
		}
	}
	return admitted
}

func validReference(name branches.Name, id branches.ID) error {
	if strings.TrimSpace(string(name)) == "" || strings.TrimSpace(string(id)) == "" {
		return fmt.Errorf("%w: branch name and id must be nonblank", ErrInvalidConfiguration)
	}
	return nil
}

func wireSequenceNumbers(values []events.SequenceNumber) []uint64 {
	numbers := make([]uint64, len(values))
	for i, value := range values {
		numbers[i] = uint64(value)
	}
	return numbers
}

func branchTime(value *contracts.SerializableDateTimeOffset) (time.Time, error) {
	if value.GetValue() == "" {
		return time.Time{}, nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, value.GetValue())
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: branch time %q", ErrProtocol, value.GetValue())
	}
	return parsed, nil
}

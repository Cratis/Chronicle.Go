---
title: Rehearsals and branches
description: Register Chronicle rehearsals, start leased branches of a namespace, work in them from Go and tell from an event's context where it was appended.
---

A rehearsal is a stage inside the production deployment with its own data. It
sees production, and nothing it does changes production. A branch is a copy of
production, or of a rehearsal, that application code starts at runtime for a
simulation or a long-running process. It lives only as long as its lease is
renewed. Both belong to a namespace, and the kernel keeps a catalog of them.

This page covers the Go client. The
[Chronicle documentation](https://github.com/Cratis/Chronicle/blob/main/Documentation/rehearsals/index.mdx) explains how
the kernel stores, overlays, replays and merges rehearsals and branches. This
reference assumes a connected `*chronicle.EventStore`; see
[Get started](clients/go/getting-started.md). Rehearsals and branches need a
kernel that serves the `Branches` service, Chronicle 19.239.0 or later. The
client returns a kernel's gRPC errors, such as `Unimplemented`, unchanged.

## Rehearsals

The application declares its rehearsals and registers them when it starts. A
`branches.RehearsalName` starts with a letter and holds at most 32 letters,
digits and `-`. `Production` and `Main` are reserved, and names are compared
ignoring case. The empty name means production. Invalid names fail with
`branches.ErrInvalidRehearsalName`, which wraps
`chronicle.ErrInvalidConfiguration`, before any request is sent.

Merging a rehearsal into production is off unless the application opts in when
registering it:

```go
func registerRehearsals(ctx context.Context, store *chronicle.EventStore) error {
    return store.Branches().RegisterRehearsal(ctx, "Staging", false)
}
```

Registering the same rehearsal again changes nothing, unless the merge setting
differs. Rehearsals have no lease.

## Branches

A branch has a `branches.Name` that says what kind of work it holds, such as
`Simulation`, and a `branches.ID` the application chooses so it can get the same
branch back later. `branches.IDFromUUID` uses the canonical form of a UUID, as
the .NET client does for a `Guid`. `Start` forks production;
`StartFromRehearsal` forks a registered rehearsal. A branch is never forked from
another branch.

A `branches.Lease` is required: how long the branch lives without being renewed,
and how long it stays renewable or mergeable after it expires. There is no
default and no upper limit. A duration or grace period that is not positive
fails with `branches.ErrInvalidLease` before any request is sent. Leases travel
as .NET `TimeSpan` ticks, so precision below 100 ns is dropped.

```go
func startSimulation(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID) (*chronicle.Branch, error) {
    lease := branches.Lease{Duration: 48 * time.Hour, GracePeriod: 7 * 24 * time.Hour}
    return store.Branches().Start(ctx, "Simulation", branches.IDFromUUID(simulationID), lease, "what-if")
}

func keepSimulationAlive(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID) error {
    branch, found, err := store.Branches().Get(ctx, "Simulation", branches.IDFromUUID(simulationID))
    if err != nil || !found {
        return err
    }
    switch branch.Status() {
    case branches.Active, branches.Expiring, branches.Expired:
        _, err = branch.Renew(ctx)
    }
    return err
}
```

`Get` returns `found == false` for a branch the kernel does not know.
`ListOpen` returns the branches with a name that have not ended; rehearsals are
never listed. A `*chronicle.Branch` is a snapshot. `Renew`, `Discard` and
`Merge` return the branch as the kernel reports it afterwards and leave the
snapshot they were called on unchanged. When the branch is gone by then, they
fail with `branches.ErrNotFound`. A failed kernel envelope is returned as
`*chronicle.EnvelopeError`.

The kernel removes what a branch stored before `Discard` returns. Kernels
19.240.0 to 19.242.0 can stall that removal while the branch's projections are
still catching up on its events
([Chronicle#6811](https://github.com/Cratis/Chronicle/pull/6811) fixed it in
19.242.1). The discard then fails after the kernel's 30-second call timeout, but
the branch is discarded all the same. On such a kernel, read the branch with
`Get` after a failure before acting on it again, and give `Discard` a context
deadline beyond 30 seconds.

| Status | Meaning |
| --- | --- |
| `branches.Active` | In use; the lease is not close to running out |
| `branches.Expiring` | The lease is close to running out; still writable |
| `branches.Expired` | Read-only; can still be renewed or merged until the grace period ends |
| `branches.Merged` | Merged into its origin; ended |
| `branches.Discarded` | Discarded on purpose; ended |
| `branches.Purged` | The grace period ran out and the data was removed; ended |

## Working in a rehearsal or branch

A rehearsal or branch is worked in through an event store of its own:
`Branches().ForRehearsal(ctx, name)` for a rehearsal and `EventStore(ctx)` on a
branch. The rehearsal's store uses the namespace `{namespace}~{rehearsal}`, with
the rehearsal name lowercased. The branch's store uses the namespace the kernel
reports for it. Both are ordinary cached `*chronicle.EventStore` handles.
Everything appended through them lands in the rehearsal or branch, and reads,
including read models, see the rehearsal or branch over its origin.

Opening such a store registers event types, read models, constraints and
observers as for any store, but it does not ensure the namespace. The kernel
refuses to ensure a namespace that contains `~`, and it already knows the
rehearsal or branch from `RegisterRehearsal` or `Start`. Open the scoped store
through `ForRehearsal` or `Branch.EventStore`, or with
`chronicle.WithNamespace` and the scoped namespace. Do not pass a scoped
namespace to `Namespaces().Ensure`.

With MongoDB storage, the kernel keeps a rehearsal or branch in the database
`{store}+es+{namespace}~{suffix}`, and MongoDB allows at most 63 bytes in a
database name. Keep store and namespace names short enough for the longest
rehearsal or branch suffix, or the kernel refuses to register or start it.

Register event types, read models and observers in the client's registry as
usual. They apply to every rehearsal and branch of the store.

```go
// SimulatedPriceChanged is appended to a simulation, never to production.
type SimulatedPriceChanged struct {
    Price float64 `json:"price"`
}

func simulatePrice(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID, productID events.SourceID, price float64) (*chronicle.Branch, error) {
    lease := branches.Lease{Duration: 4 * time.Hour, GracePeriod: 24 * time.Hour}
    branch, err := store.Branches().Start(ctx, "Simulation", branches.IDFromUUID(simulationID), lease, "pricing")
    if err != nil {
        return nil, err
    }
    simulation, err := branch.EventStore(ctx)
    if err != nil {
        return nil, err
    }
    result, err := simulation.EventLog().Append(ctx, productID, SimulatedPriceChanged{Price: price})
    if err != nil {
        return nil, err
    }
    return branch, result.Err()
}
```

### Reactors

Reactors run in rehearsals as they do in production. A branch is for trying
things out without effects, so no reactor runs in a branch unless it opts in for
the branch's name with `reactors.RunsInBranch`. Repeat the option for more names.
Names are compared exactly.

A rehearsal or branch handle inherits the
[registration mode](connection-strings/lifecycle.md#choose-what-a-handle-registers)
of the handle it came from. A restricted mode runs no reactors in either.

```go
// QuoteRequested asks for a quote.
type QuoteRequested struct {
    Amount float64 `json:"amount"`
}

func registerQuoteCalculator(registry *chronicle.Registry) error {
    return chronicle.RegisterReactorHandler(registry, "quote-calculator",
        func(ctx context.Context, event QuoteRequested) error {
            return nil
        },
        reactors.RunsInBranch("Simulation"))
}
```

The client learns a branch's name when its store is opened through
`Branch.EventStore`. A branch namespace opened any other way, for example with
`chronicle.WithNamespace`, runs no reactors. This also holds when that handle was
cached before `Branch.EventStore` was called.

## Merging

Merging appends the events of a rehearsal or branch to its origin and ends it.
It never changes what the origin already has. Merge every event, or pass the
sequence numbers of the events to merge:

```go
func acceptSimulation(ctx context.Context, store *chronicle.EventStore, simulationID uuid.UUID, accepted []events.SequenceNumber) error {
    branch, found, err := store.Branches().Get(ctx, "Simulation", branches.IDFromUUID(simulationID))
    if err != nil {
        return err
    }
    if !found {
        return branches.ErrNotFound
    }
    _, err = branch.Merge(ctx, accepted...)
    return err
}

func promoteStaging(ctx context.Context, store *chronicle.EventStore) error {
    return store.Branches().MergeRehearsal(ctx, "Staging")
}
```

A rehearsal can only be merged when it was registered to allow it. Merging a
rehearsal deletes it; the next use recreates it fresh and empty.

## Where an event was appended

`events.Context` carries the rehearsal and branch an event was appended in, for
reactors, reducers, event sequence reads and read-model snapshots. `Rehearsal` is
empty and `Branch` is nil for production, and for every event from an older
kernel.

Kernels before 19.243.1 send no branch with an event, so `Branch` is nil even
for the events appended in a branch there. `Rehearsal` arrives. To know that you
work in a branch on such a kernel, keep the `*chronicle.Branch` you opened the
store from.

```go
func describe(eventContext events.Context) string {
    switch {
    case eventContext.Branch != nil:
        return fmt.Sprintf("branch %s/%s", eventContext.Branch.Name, eventContext.Branch.ID)
    case eventContext.Rehearsal != "":
        return "rehearsal " + string(eventContext.Rehearsal)
    default:
        return "production"
    }
}
```

The snippets on this page are compiled and run against a fake kernel by
`example_rehearsals_test.go`.

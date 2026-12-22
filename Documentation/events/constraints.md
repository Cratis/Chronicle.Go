---
title: Enforce event constraints
description: Declare uniqueness and stream closure rules, and inspect violations reported at append time.
---

Use constraints when a value or event lifecycle must remain unique, or when a closing event must prevent later appends. Chronicle checks the rule inside the append; a client-side lookup cannot replace it. Constraint APIs are experimental in the v0.x Go SDK.

## Model-bound constraints

Put `chronicle:"unique"` on a top-level event field, or specify
`unique(name="email",message="Already used",sequences=["event-log"])` inside the
Go struct tag (escape the inner quotes). Register the event normally; no
`AddConstraint` call is needed for its tags. See the
[event declaration example](event-types.md#model-bound-event-metadata).

Declarations with the same name across registered events become one constraint.
Names default to the **Go field name**, not the serialized name; use stable
explicit names for cross-language events. Paths come from the same serialization
plan as the payload, including JSON overrides and the client's naming policy.

Same-name fields on one event form an ordered composite. This is a deliberate
Go improvement: the referenced C# provider calls `On` repeatedly for that event,
which its builder rejects. Go calls the existing builder once per event with all
its fields; it does not add another uniqueness engine. A duplicate `unique`
directive on a single field still fails.

For per-source lifecycle uniqueness, register with
`events.WithUnique(events.Unique{Name: "account-lifecycle", Message: "Already open"})`.
The empty name defaults to the Go type name. Events sharing that name are mutually
exclusive until a remover occurs. Only one type-level Unique declaration is allowed.
Property and lifecycle constraints cannot share a name.

Register a removal event with `events.WithRemoveConstraints("email", "account-lifecycle")`.
Every matching remover is attached through `RemovedWith`; calls accumulate and
duplicate names coalesce. Unknown names fail at `NewClient` rather than silently
failing to release a claim. For explicitly built constraints, use `RemovedWith`
directly instead.

Sequence restrictions merge in declaration order; **any unrestricted declaration
makes the whole constraint unrestricted**. Property messages use the first nonempty
message in registration/field order. Lifecycle messages select the violating
event's nonempty message, then the first nonempty message in that group; no message
preserves kernel text. Blank sequence IDs fail rather than disappearing silently.

`AddConstraint` continues to reject duplicate explicit names. An explicit definition
colliding with a tag-derived name fails with `DeclarationError` at `NewClient`.
Use `registry.ConfigureDeclaredConstraint(name, func(*constraints.Builder))` to
explicitly compose a derived constraint with `IgnoreCasing`, scope, additional
`On` events or `RemovedWith` events. The callback runs once per client snapshot,
using declaration paths, then naming-policy rebinding applies to the result.
Do not perform I/O or mutate the registry in that callback. Renaming the constraint,
foreign event descriptors and unknown composition names fail atomically.

## Declare and register a unique value

For an explicit-builder alternative to field tags, register participating events first, build the definition, then call `Registry.AddConstraint` before constructing the client with `WithRegistry`. The client registers constraints after event types and waits for acknowledgement before returning a store or dispatching an append. Reconnection replays those registrations. Do not redeclare the same constraint through both routes. To extend a tag-derived declaration, use the composition callback described above.

This excerpt from the [executable example](https://github.com/Cratis/Chronicle.Go/blob/main/examples/constraints/main.go) uses its `EmailReserved` event (`Email string`, tagged `json:"email"`) and empty `EmailReleased` event. It reserves the address across event sources, ignoring casing, until the owning source appends a release event:

```go
func declarations() (*chronicle.Registry, error) {
    registry := chronicle.NewRegistry()
    reserved, err := chronicle.RegisterEvent[EmailReserved](registry, events.WithID("email-reserved"))
    if err != nil {
        return nil, err
    }
    released, err := chronicle.RegisterEvent[EmailReleased](registry, events.WithID("email-released"))
    if err != nil {
        return nil, err
    }
    unique, err := constraints.UniqueValues("UniqueEmail").
        On(reserved.Descriptor(), "email").
        IgnoreCasing().
        RemovedWith(released.Descriptor()).
        WithMessage("That address is already reserved ({PropertyName}).").
        Build()
    if err != nil {
        return nil, err
    }
    if err = registry.AddConstraint(unique); err != nil {
        return nil, err
    }
    return registry, nil
}
```

The example imports `chronicle`, `constraints`, and `events` from `github.com/cratis/chronicle.go`. Go scans field declarations only on explicitly registered roots and has no package-global registry. Both `WithRegistry` and `WithRegistryForStore` take frozen snapshots at `NewClient`; editing a registry later does not update an existing client. To add a constraint at runtime, [register it on the store](#add-a-constraint-to-a-connected-store). A store-specific registry replaces the default one, including constraints. `EventStore.Constraints()` returns a defensive copy of its definitions.

## Choose the constraint kind

| Builder | Meaning | Name default |
| --- | --- | --- |
| `constraints.UniqueValues(name).On(event.Descriptor(), paths...)` | The ordered property combination is unique across sources; its owner may reclaim it | Explicit nonblank name required |
| `constraints.UniqueEventTypes(first.Descriptor(), others...)` | At most one covered occurrence per source in an open lifecycle, even across different covered types | First event's persisted type ID; override with `WithName` |

For a composite key, pass several paths in **one** `On`, such as `"tenant", "email"`. A second `On` adds another event type to the same constraint; its corresponding paths may have different names. Calling `On` twice for the same event ID is invalid. Use exact serialized JSON names, including `json` tags; nested paths use dots, such as `"contact.emailAddress"`. Paths are checked against the event schema, not guessed from Go field names.

Group mutually exclusive event types in one `UniqueEventTypes` declaration. Registry names must be unique; separate same-named definitions are not implicitly merged. Empty names, missing events or properties, invalid paths and foreign/unregistered descriptors fail with `ErrInvalidConfiguration`. Build returns an immutable definition; the builder itself is not concurrency-safe.

## Choose property-value retention

`UniqueValues` defaults to `constraints.PerEventSource` (zero). The owner keeps
one current value: claiming a replacement releases its previous value. Select
`WithMode(constraints.PerValue)` to retain every value the source has claimed
until its removal event. In either mode, the same owner may reclaim a value;
other sources cannot claim a retained value.

For example, an owner claims A, then B. With `PerEventSource`, another source
can claim A, but not B. With `PerValue`, both A and B remain reserved to the
owner. An owner's `RemovedWith` event releases all its retained values within
the matching scope and sequence; it need not carry those properties. Another
source's remover cannot release them.

Mode is independent of `PerEventSourceType`, stream scope and sequence selection.
It applies only to property constraints, not `UniqueEventTypes`. Repeated valid
`WithMode` calls use the last selection. Unknown values and any use on an
event-type builder fail `Build` with `ErrInvalidConfiguration`. `Definition.Mode()`
returns the frozen selection; it is zero and meaningless for event-type constraints.

Field `unique` tags keep the same zero default. To select retention for a
tag-derived constraint, call `b.WithMode(constraints.PerValue)` inside the existing
`Registry.ConfigureDeclaredConstraint` callback; there is no new tag option.
See the [executable mode example](https://github.com/Cratis/Chronicle.Go/blob/main/constraints/example_test.go).

## Release and scope claims

`RemovedWith(descriptors...)` applies to both kinds. Repeated calls are additive and duplicate IDs coalesce. Any declared remover releases the **appending source's** claim or lifecycle. Another source's removal cannot release the owner's claim. Removing a claim does not erase historical events.

| Builder method | Behavior and default |
| --- | --- |
| `IgnoreCasing()` | Opts into the kernel's case-insensitive property comparison; default is case-sensitive. Values are not trimmed. Invalid for event-type constraints |
| `PerEventSourceType()` | Adds the appending event's source type to the claim's scope |
| `PerEventStreamType()` | Adds its stream type |
| `PerEventStreamID()` | Adds its stream ID |
| `ForEventSequences(ids...)` | Restricts validation and indexing; repeated calls union IDs in declaration order |
| `ForEventLog()` | Adds `event-log` to that selection |

Scope dimensions combine; omission adds no extra dimensions. Source ID identifies the owner, not an optional dimension. Every namespace and sequence has separate constraint state. **No sequence selection means all sequences**, including outbox, rather than just the event log. Scope and sequence selection also govern removers.

The kernel owns batch semantics. A rejected [atomic batch](batches.md) persists none of its events. Event-type lifecycle removals can open a new cycle for later events in the same batch; do not assume property-value claims have identical intermediate-release semantics.

## Close a stream by appending an event

Use `constraints.ClosesStream` with a nonblank owner name and at least one
closing event descriptor. Use `ReopenedBy` to name events that remove this
owner's closure on the same scope. Reopening cannot remove a manual closure
from `CompleteStream` or a closure owned by another declaration.

```go
definition, err := constraints.ClosesStream("order-finalized", finalized.Descriptor()).
    ReopenedBy(reopened.Descriptor()).
    ForEventLog().
    WithMessage("Order closed at event {ClosedAtSequenceNumber}").
    Build()
```

By default, closures match the source ID, stream type, and stream ID of the
closing append. Calling any of `PerEventSourceID`, `PerEventSourceType`,
`PerEventStreamType`, or `PerEventStreamID` replaces that default with the set
of dimensions you select. `EventStreamIDFrom("order.streamId")` includes the
stream ID dimension and takes its value from that serialized payload path
instead of the append metadata. Every closing and reopening event must
expose the path; the kernel rejects the append if it cannot resolve a value.
`ForEventSequences` limits the declaration to selected sequences.

Register the built definition with `Registry.AddConstraint`,
`RegisterConstraintFactory`, or `store.RegisterConstraint`. The kernel must
advertise `closes-stream-constraints` during compatibility preflight. Without
it, registration fails with `errors.Is(err, chronicle.ErrUnsupported)` before
issuing registration RPCs. `WithSkipCompatibilityCheck` leaves the capability
unknown, so a store with a closing declaration cannot register until
compatibility is checked; the C# client sends the declaration when it cannot
see the capabilities.

A later append to a closed scope is rejected with a `constraints.StreamClosed`
violation. Inspect `constraints.ClosedBy` for the owner (empty for a manual
closure) and `constraints.ClosedAtSequenceNumber` for the closing position in
`Violation.Details`. `WithMessage` renders the named declaration's message for
its own closure; `Violation.ConstraintName` still carries the kernel's
`closed-stream` name. Invalid closing or reopening scopes instead return a
`constraints.ClosesStreamConstraint` violation.

## Add a constraint to a connected store

Use `store.RegisterConstraint` to add one built definition to a connected
store. Build it with descriptors from `store.EventTypes()` so the paths use the
store's naming policy. All participating and removal events must already be
registered for the store.

```go
claimed, ok := store.EventTypes().Lookup(EmailReserved{})
if !ok {
    return fmt.Errorf("EmailReserved is not registered for this store")
}
definition, err := constraints.UniqueValues("accounts-unique-email").
    On(claimed, "email").
    Build()
if err != nil {
    return err
}
registration, err := store.RegisterConstraint(ctx, definition)
```

- `registration.Published` means the constraint is in the store's desired set,
  visible through `Constraints()` in every namespace. Publication invalidates
  the store's issued decision guards. Cancellation before publication leaves
  the store unchanged.
- `registration.Outcome` describes the namespace's registration pass. If
  `Published` is true and `err` is non-nil, the definition is retained: call
  `WaitForRegistration` rather than submitting it again. A confirmed refusal
  rolls back only pending additions in the refused submission. An in-call
  rollback returns `Published=false`. Reconnect replays the complete desired
  constraint set. Adding a constraint does not resend
  read-model or projection definitions.

Before a dependent write, call `registration.Wait(ctx)` if the addition was
published. It reports this addition's disposition, even after the registering
call was canceled: `nil` means registered, and a `RegistrationError` means it
was rolled back. `WaitForRegistration` can succeed on a replacement snapshot
that does not include the refused addition.

Successful registration acknowledges that the kernel persisted the definition.
On a store with history, acknowledgement can arrive before reindex catch-up
finishes. Until it finishes, governed appends can be rejected with
`eventsequences.ConstraintIndexUnavailable`. Nothing is stored on that refusal;
treat it as retryable and retry the unchanged append after a delay. This is
different from a constraint violation, which is not retryable without a change
in state. Existing duplicates are not rejected retroactively.

Replacement and removal are not supported by this API. The SDK refuses names
already in its desired set, but cannot see definitions owned by other clients.
The kernel upserts by name, so a collision can overwrite another client's
constraint. Use stable, application-prefixed names.

## Handle violations without retrying blindly

Check the operation error first, then `result.Err()`. `Append`, `AppendMany`, and `AppendBatch` return known constraint rejection as `Disposition == eventsequences.Rejected`, with no committed positions. Use `errors.As(result.Err(), &constraintError)` with `*eventsequences.ConstraintError`, or inspect `result.ConstraintViolations` directly.

Each violation preserves `ConstraintName`, `Type`, `EventTypeID`, `SequenceNumber`, `Message`, and the complete `Details` map, including unfamiliar future keys. A composite conflict can produce one violation per property. `constraints.PropertyName` and `constraints.PropertyValue` identify the standard property detail keys. The sequence number identifies the conflict reported by the kernel; it is not a newly committed position.

`WithMessage(template)` or `WithMessageProvider(func(constraints.Violation) string)` supplies client-side text. The last call wins. Exact `{DetailKey}` placeholders are replaced with detail values; unknown placeholders remain. Empty text preserves the kernel message. Providers run once per matching returned violation, may run concurrently, and receive copied details. They must synchronize captured state. Detail values are inserted literally, never interpreted recursively as templates. Built-in violations without a matching definition keep their kernel messages.

Details may contain identifying values. Avoid logging them or putting `{PropertyValue}` in public messages unless your application deliberately permits that disclosure. A transport or execution error can mean an **unknown** write outcome, not constraint rejection; see [append results](appending-events.md). Never retry an unknown outcome blindly.

## Run the example

With a disposable development kernel running as described in [getting started](../clients/go/getting-started.md), run from the repository root:

```sh
go run ./examples/constraints
```

Expected output:

```text
Competing claim rejected: UniqueEmail
Owner released; new claim committed
```

The program also verifies that the rejected event was not persisted. Set `CHRONICLE_INTEGRATION_CONNECTION_STRING` to select another development endpoint. It creates a uniquely named store each run and permits a self-signed development certificate. Reset data by removing only your disposable kernel's storage; use validating TLS and explicit credentials in production. See [parity and limitations](../parity.md) for C# translation differences and the supported kernel baseline.

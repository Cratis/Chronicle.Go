---
title: Add a projection to an existing store
description: Register a new ordinary read model and projection at runtime while existing readers keep working, and interpret the registration outcome accurately.
---

For declarations prepared before client construction, start with the [startup projection guide](index.md#model-bound-declarations). This page covers the separate store-level addition workflow.

Use `store.RegisterProjection(ctx, declaration)` to add a new ordinary projection
and its new read model after obtaining an `EventStore`. The declaration uses the
same `readmodels.Define`, model-bound tags and projection builders as startup.
Its exact event generations must already belong to the selected store.

The [compiling external-caller example](https://github.com/Cratis/Chronicle.Go/blob/main/example_runtime_projection_test.go)
shows declaration, registration, append and a typed reader. It requires a local
development kernel. The kernel integration test exercises eventual typed
materialization, preservation of earlier definitions, reconnect and acquisition
of a new namespace. With its `StockView` type and already acquired `store`, the
registration step is:

```go
model, err := readmodels.Define[StockView]()
if err != nil {
    return err
}
registration, err := store.RegisterProjection(ctx, projections.ModelBound(model))
```

Inspect both `registration.Published` and `err` before deciding whether to retry.

## Supported additions

This first runtime workflow admits active, unclassified models and inputs with
scalar fields. It rejects existing model types, identifiers, containers or
producer identities, even when a different schema, generation or sink makes a
replacement look like an addition. Variants and globals are rejected from their
authoring metadata, not inferred from their lowered wire representation.

Passive models, relationships, nested/derived shapes, open-ended subscriptions,
external-store subscriptions and protected inputs/models are unsupported. This
API does not add other artifact families or unregister or replace definitions.
Replacement is refused for every runtime family because the kernel applies a
changed definition in place, with replay or reindexing. Go sends no registration
version, so two instances with different definitions can override each other.
Seed reference data after connect with
[`PrepareSeeds`](../events/seeding.md#seed-a-connected-store).
Use [`RegisterReactor`](../reactors.md#add-a-reactor-to-a-connected-store),
[`RegisterReducer`](../reducers.md#add-a-reducer-to-a-connected-store) or
[`RegisterConstraint`](../events/constraints.md#add-a-constraint-to-a-connected-store)
for those additions.

## Publication and acknowledgement

`ProjectionRegistration` contains two independent facts:

- `Published` reports local publication, not remote application or current
  membership in the desired state. Cancellation before publication leaves that
  state unchanged.
- `Outcome` is the existing `RegistrationOutcome`: actual stage acknowledgements,
  failures and retries. It is not evidence that an observer attached or that
  materialization, replay or evolution finished.

The SDK publishes one coherent store snapshot before registering it. A
confirmed refusal can roll back only pending additions covered by the refused
submission. Later additions keep their own disposition, and acknowledged
definitions are not removed. The call returns `Published=false` with a
`RegistrationError` when it observes the rollback before cancellation. Rollback
publishes a new snapshot and invalidates prior guards. This changes local desired
state, not previously accepted kernel definitions. For a transient failure that
leaves the outcome pending, call `WaitForRegistration` rather than resubmitting
it. A [failed batch status](#failed-batch-status) is different. Canceling the
caller stops its wait. The generation still handles the result of admitted
dispatch, including a refusal that arrives after the caller has returned.
Never blindly retry an application append whose outcome is unknown.

Before a dependent write, call `registration.Wait(ctx)` if the registration was
published. It returns `nil` when registered, a `RegistrationError` if the
addition was rolled back, or an error matching
`ErrProjectionRegistrationOutcomeUnknown` if the batch may have partially
applied. Do not treat an indeterminate addition as registered or rolled back. A result with no publication returns
`ErrNotPublished`, including a zero-value result. `Wait` does not start work and
can return a context error or `ErrClosed` while the disposition is pending.
`WaitForRegistration` retries retained state at the store level: it can succeed
on a replacement snapshot after the original addition was removed from local
desired state. Neither wait proves observer attachment or materialization.

With an acknowledged predecessor, the new model is registered before an additive
projection request with explicit `FullSet=false`. A new generation, an uncertain
model stage or accumulated unacknowledged additions instead registers the complete
current model set before the complete projection set. No subset is labeled full.

The Go SDK uses a content-derived registrant to poll the status of each exact
submission. On Chronicle 19.261.2 the previous empty registrant did not retire
projections. A content-derived registrant does not retire projections either:
submitting under the same registrant always describes the same set. Avoid
sharing projection IDs with clients that use a stable registrant. A Go
submission can take ownership of a shared ID and prevent the other client from
retiring it later.

## Failed batch status

At the Chronicle 19.261.2 pin, the
[projection manager](https://github.com/Cratis/Chronicle/blob/3bbb50e01b3a02574316b97bb47823b37ef2b8e7/Source/Kernel/Core/Projections/ProjectionsManager.cs)
can persist successful definitions before reporting a batch failure. The
[registration status contract](https://github.com/Cratis/Chronicle/blob/3bbb50e01b3a02574316b97bb47823b37ef2b8e7/Source/Kernel/Protobuf/projections.proto)
reports state, revision, applied revision and failure text, but no
per-projection disposition. The SDK does not parse that text or infer rollback.

The registration error and each pending receipt covered by the failure match
`ErrProjectionRegistrationOutcomeUnknown` via `errors.Is`; callers can still
use `errors.As` with `*ProjectionRegistrationNotAppliedError`. `Published=true`
records the local publication. The SDK removes those additions and their model
definitions from its desired state so later submissions, append admission and
other additions do not depend on retrying them. Previously acknowledged
projections are not removed. `WaitForRegistration` can succeed on this reduced
snapshot, but the original receipts stay outcome-unknown.

In the pinned kernel, a full set can retire an omitted definition only when
its owner and recorded registrant match the submission
([retirement implementation](https://github.com/Cratis/Chronicle/blob/3bbb50e01b3a02574316b97bb47823b37ef2b8e7/Source/Kernel/Core/Projections/ProjectionsManager.Retirement.cs));
a delta does not retire omissions. Omitting an addition changes Go's full-set
payload and therefore its registrant. Any previously applied projection can
remain registered and continue processing events. The SDK neither unregisters
it nor proves what happened to its data or observer.

If you need the projection, resolve the reported failure and call
`RegisterProjection` again with that declaration (corrected if necessary).
Check the new receipt for acknowledgement. Success does not change the original
receipt or prove materialization. A failed batch status does not by itself trip
the `ErrDestructiveRegistrationUnknown` latch; an independently set latch still
refuses new declarations.

## Unknown destructive requests

An in-flight cumulative projection request blocks new publication. If dispatch
has an unknown outcome, the client permanently refuses future additions for that
store with `ErrDestructiveRegistrationUnknown`. A later acknowledgement, reconnect
or readback cannot clear that uncertainty. Client recreation is not a proven
remote ordering fence either.

The refusal does **not** make ordinary `Ready`, `WaitForRegistration`, reads or
appends fail after their current registration stages are acknowledged. If a
published addition's cumulative attempt becomes uncertain and a retry succeeds,
the call returns `Published=true`, the real successful outcome, **and** the
sentinel. This signals that later additions are disabled, not that the successful
acknowledgement was withdrawn.

Coordination is local to one client and logical store, shared by all namespaces
and retained even when initial handle acquisition fails. Another client submitting
definitions for the same owner is outside this guarantee. Same-root asynchronous
evolution, replay and repair retain their existing kernel limitations; this is
not a remote quiescence or idempotence guarantee.

## Snapshot and decision ownership

New `ReadModels()` calls use the latest root. Previously acquired readers retain
their original schemas, producers and callbacks. `Client.Catalogs(store)` reports
the latest selected-store snapshot without constructors, namespaces or network
I/O. Other stores sharing the initial registry do not acquire the addition.

Publication invalidates all older issued and enrolled decision guards for that
store across namespaces. An old decision reader cannot mint fresh evidence after
publication; acquire a new reader and make a new decision read. Unrelated-store
guards remain valid. Tokens are still SDK evidence, not authenticated server
proofs or protection against server-side definition/history ABA changes.

Sequence handles, event catalogs, append subscriptions and already prepared batch
bytes, event generations and metadata do not change. Close competes with local
publication and final dispatch admission; work already admitted may invoke the
raw transport after Close starts. Cancellation does not join remote execution.

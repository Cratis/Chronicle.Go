---
title: Chronicle operations from Go
description: Inspect alerts and failed work, register event sources, and administer namespaces, observers, and jobs from Go with the Chronicle client.
---

Use `store.Observers()` to inspect observer state and failures, and `store.Jobs()`
to inspect the work scheduled by an explicit replay. Both services retain the
store handle's namespace and connection lifecycle. They do not start recovery
workers or retry administration mutations.

This reference assumes a connected `*chronicle.EventStore`; see
[Get started](clients/go/getting-started.md) for registration and connection setup.
The [executable examples](https://github.com/Cratis/Chronicle.Go/blob/main/observation/example_test.go)
use an offline transport to demonstrate result handling without a server.

## Read open alert incidents

`store.Alerts()` reads incidents in the handle's store and namespace. Use
`GetOpenIncident(ctx, id)` for a lookup, `GetOpenIncidents(ctx, query)` for a
page, and `GetOpenIncidentCounts(ctx)` for counts grouped by condition and
severity. Check readiness on every result: a nil incident or empty page while
catching up does not establish that no incidents are open. For pagination,
pass `page.Next` back as `query.After` until `page.Next` is nil. An out-of-scope
reply or a lookup with the wrong incident ID is a protocol error, not partial data.

Subscriptions are unsupported. The offline [alert query example](https://github.com/Cratis/Chronicle.Go/blob/main/example_alerts_event_sources_test.go)
(`ExampleEventStore_Alerts`) shows how to handle readiness and walk a page cursor.

## Register event sources

`store.EventSources().Register(ctx, definitions...)` adds or replaces the named
client-owned definitions in the event store; it does not remove omitted names.
Registration is store-wide, not namespace-specific. Source and stream names must
be nonblank and have no leading or trailing whitespace. Registration does not
automatically configure Go append concurrency. See the
[offline registration and append example](https://github.com/Cratis/Chronicle.Go/blob/main/example_alerts_event_sources_test.go)
(`ExampleEventStore_EventSources`) and [append routing](events/appending-events.md#attribute-an-append-to-a-registered-source).

## Remove a namespace

`store.Namespaces().Remove(ctx, target)` irreversibly removes the **explicit target**
from the handle's logical event store. Namespace selection is not authorization:
a handle selected for the default namespace or a different namespace still sends
`target`, unchanged. The SDK rejects only blank or whitespace-only targets locally.
It does not ask for confirmation, grant permissions or perform an authorization
preflight. There is no automatic retry or older-kernel fallback; an older kernel
can return gRPC `Unimplemented`.

**Before calling, stop every client using the target namespace.** This is an
operator prerequisite from C# `IEventStore.RemoveNamespace`, not a kernel-enforced
quiescence check or an SDK barrier. Use a separate handle selected for the default
or another namespace to avoid using the target yourself; that handle is not an
administrative credential and proves nothing about other clients being stopped.
The pinned kernel maps this command to store `Manage` access by default. Whether
that access is enforced depends on the kernel's authentication and entitlement
configuration, including audit mode. Do not assume a role check from the Go handle.

The kernel forgets the namespace, unsubscribes and removes its observers, removes
their persistent reminders (including observers found only through reminders),
drops the data Chronicle stores for the namespace and deletes its namespace record.
This does **not** promise to erase arbitrary application-owned external read-model
sinks. Removing a missing namespace does nothing. The kernel rejects the default
namespace case-insensitively and rejects the system event store.

A successful call means the kernel returned an authorized command envelope without
fatal validation or execution diagnostics. Failed envelopes remain inspectable as
`*chronicle.EnvelopeError`; context and gRPC status identities are preserved. An
error, cancellation or lost reply does **not** prove rollback: removal may already
have started or partially completed. Inspect state before an explicit retry.

The call does not evict cached stores, close or invalidate already-issued handles,
cancel watches or stop registrations, seeders or other clients. Opening or using a
target-scoped `EventStore` can ensure and recreate that namespace. Keep it stopped
until removal has been verified; do not use it to check that the namespace is gone.
Use `Namespaces().List(ctx)` from a separate scope instead.

The [offline executable removal example](https://github.com/Cratis/Chronicle.Go/blob/main/example_namespaces_removal_test.go)
demonstrates the call without deleting real data. The pinned source contracts and
the distinction between local transport checks and CI-only kernel evidence are in
[namespace removal parity](parity.md#namespace-removal).

## Read observer state and failures

| Call | Result |
| --- | --- |
| `Observers().List(ctx)` | Immutable observer snapshots in the current namespace |
| `Observers().Get(ctx, id, sequence)` | One snapshot; `nil, nil` for gRPC NotFound |
| `Observers().FailedPartitions(ctx, id)` | Failure records with every attempt; empty ID selects all observers |
| `sequence.TailForObserver(ctx, eventTypes)` | Matching **source** tail and an explicit presence boolean; not an observer checkpoint |

Use `Information.EventTypes()` or a reactor plan's declared types for the tail
filter. Empty filters fail instead of reading the unfiltered sequence tail.
`Information.LastHandled()`, `Next()` and `Tail()` preserve reserved sequence
sentinels, including `events.Unavailable`. Position zero is valid.

`SubscriptionKnown()` is true only for `Get`: the kernel does not query live
subscriptions when building `List`. A listed `IsSubscribed() == false` means
**unavailable**, not confirmed disconnected. Neither value proves producer
readiness. `IsReplayable()` preserves protobuf-net's default-true policy and
explicit false for reactor-wide `OnceOnly` declarations.

Failure snapshots preserve partition identity, failure kind, timestamp and offset,
messages, stack trace, resolution and quarantine flags. Clearing a quarantine is
not the same as resolving a failed attempt. Diagnostic text may contain sensitive
application data; do not log whole snapshots indiscriminately.

Snapshots and their nested collections are immutable: accessors return value
copies or detached slices. Holding a snapshot does not refresh it.

## Replay, recovery and removal

All mutations require an explicit caller request and context.

| Call | What an acknowledged result establishes |
| --- | --- |
| `Replay(ctx, id, sequence)` | The server returned a real `jobs.Handle` with a nonzero job UUID |
| `ReplayPartition(ctx, id, sequence, partition)` | The partition replay command was acknowledged; this RPC returns no job ID |
| `RetryPartition(ctx, id, sequence, partition)` | One of `RecoveryStarted`, `PartitionNotFound`, `ObserverQuarantined`, `PartitionQuarantined` or `RecoveryAccepted` |
| `ClearPartitionQuarantine(ctx, id, sequence, partition, retryImmediately)` | The clearing outcome, or `QuarantineAccepted`; retry outcome is meaningful only when requested and the fence was cleared |
| `ClearObserverQuarantine(ctx, id, sequence)` | The observer-level clearing command was acknowledged |
| `ClearFailedPartitions(ctx, id, sequence)` | The failure-clearing command was acknowledged, not the underlying problem repaired |
| `Remove(ctx, id)` | Resolve the stored sequence, then return `Removed`, `ObserverNotFound`, `ObserverActive` or `ObserverSubscribed`, with a blocking namespace when supplied |
| `RemoveFrom(ctx, id, sequence)` / `information.Remove(ctx)` | Validate the explicit/snapshot sequence against the current definition before requesting the same store-wide removal |

Since Chronicle 19.240.0 the kernel accepts `RetryPartition`,
`ClearPartitionQuarantine` and `FastForward` as jobs and answers at once with
`RecoveryAccepted`, `QuarantineAccepted` or `FastForwardAccepted`. Acceptance
does not say what became of the request: the job carries it out when the
observer can serve it, so observe the failed partitions or the observer state
for the effect.

`RetryPartition` also reaches a partition the kernel quarantined because it ran
out of automatic retries, so fix the cause before you call it. The spent retry
budget is kept: another failure quarantines the partition again. Clear the
quarantine instead when you want the automatic retries back.

Supply the observer's declared source sequence for replay and recovery. Go does
not use C# reactor replay's empty-sequence inference. An invalid replay job ID is
an error, not C#'s `JobId.NotSet` fallback.

**Persistent removal is store-wide.** The observer definition is shared across
namespaces. Removal first reads the stored definition through `List` and uses its
actual sequence. Missing, ambiguous, malformed or unsupported definition reads
fail without dispatching removal; an explicit or snapshot sequence mismatch also
fails locally. This intentionally corrects C# `IObservers.Remove`'s unsafe
`event-log` default: the kernel's subscription guard targets the supplied sequence,
but deletion removes the shared definition. With the correct sequence, the kernel
refuses removal when the observer is active or subscribed in **any** namespace.
Read-model data and sink containers remain. The lookup and mutation are not atomic
and do not fence concurrent re-registration; stop declaring applications first.

`store.UnregisterReactor`, `UnregisterReducer` and `UnregisterReadModelReactor`
only stop and join this client's local subscriptions. They do not remove persistent
records. Conversely, `Observers().Remove` does not unregister local declarations.
Stop the declaring application before permanently removing obsolete observers;
otherwise a reconnect or another client can still report them.

## Jobs: acceptance is not completion

| Call on `store.Jobs()` | Semantics |
| --- | --- |
| `List(ctx)` | Immutable job snapshots in server order |
| `Get(ctx, id)` | Search the current list, like C#; `nil, nil` means absent |
| `Steps(ctx, id)` | Immutable steps with their own UUIDs, progress and status transitions |
| `Stop(ctx, id)` / `Resume(ctx, id)` / `Delete(ctx, id)` | Command acknowledgement only |
| `WaitForCompletion(ctx, id, timeout)` | Requires actual `CompletedSuccessfully` status |
| `WaitForTerminalOrAbsent(ctx, id, timeout)` | Return a retained terminal job or `nil` for absence, like C# |
| `WaitForProgressCompleted` / `WaitForProgressStopped` | Require the corresponding server progress flag; completed progress may include failed steps |
| `WaitFor(ctx, id, timeout, predicate)` | Poll a synchronous nonblocking predicate on immutable snapshots |
| `WaitForDeletion(ctx, id, timeout)` | Observe absence only; deletion and automatic cleanup are indistinguishable |
| `WaitForJobs(ctx, typeSubstring, timeout)` | Wait for any jobs, or a case-sensitive type substring |
| `TryFindJobsOfType(ctx, typeSubstring, timeout)` | Empty result on the helper's own timeout; caller/RPC failures stay errors |
| `WaitForNoJobs(ctx, timeout, statuses...)` | Wait until none of the selected statuses remains; empty selects all |

A replay handle supports `ID`, `Get`, `Steps` and `WaitForCompletion` using its
original store and namespace. A `Job` also exposes `Handle()` and `Steps(ctx)`.
UUIDs use `github.com/google/uuid` in the API and the .NET Guid layout on the wire.

`WaitForCompletion` returns `*jobs.AbsentError` if the job is missing. Its `Seen`
field distinguishes initial absence from disappearance after a poll observed it.
Neither proves success: short successful jobs may be automatically removed, but
so may explicitly deleted jobs. `Failed`, `CompletedWithFailures` and `Stopped`
produce `*jobs.TerminalError` carrying the real snapshot. No successful job is
synthesized from counters or disappearance. Unknown numeric job/step statuses and
status-history values remain available for diagnostics. An unknown job status
never counts as terminal or successful; status waits continue until known evidence
or their deadline. Unknown observer types, owners, runtime states and failure kinds
are likewise preserved rather than failing an entire list.

Job waits poll every 50ms, default to five seconds when timeout is zero and honor
`jobs.InfiniteTimeout` without adding a deadline. The caller's cancellation or
deadline always applies. `WaitForNoJobs` deliberately corrects C#'s inverted
status-selection predicate; it does not claim completion of the removed work.

## Wait for appended events to be processed

Use the metadata-bearing append methods to retain original types and generations.
This excerpt assumes `ctx`, a registered `store`, and a registered `OrderPlaced`
event. Check the append outcome before waiting:

```go
func appendAndWaitForOperations(ctx context.Context, store *chronicle.EventStore) error {
    appended, err := store.EventLog().AppendWithMetadata(ctx, "order-42", OrderPlaced{})
    if err != nil {
        return err
    }
    if err := appended.Result().Err(); err != nil {
        return err
    }
    processed, err := appended.WaitForCompletion(ctx, store.Observers(), 0)
    if err != nil {
        return err
    }
    if !processed.IsSuccess() {
        return fmt.Errorf("processing incomplete: timed out=%t, outstanding=%v",
            processed.TimedOut(), processed.OutstandingObservers())
    }
    return nil
}
```

`AppendManyWithMetadata` and `AppendBatchWithMetadata` support the same wait.
Alternatively call `Completion()` and later pass its immutable value to
`Observers().WaitForCompletion`. For prepared batches and units of work, an
existing append notification's `Completion()` retains exact original types and
positions. `observation.NewCompletion` supports adapters that already possess
those confirmed coordinates; do not use it to reinterpret an unknown append.

A mixed batch A/B/A at positions 3/5/8 waits from position 3, with A's tail 8 and
B's tail **5**, not 8. The maximum-position entry supplies each type's generation.
A foreign store or namespace is rejected; the request uses the original sequence.
The legacy mutable `CompletionTarget` alone lacks generations and is therefore
not silently upgraded through the current event catalog.

The default server budget is five seconds, with **200ms client grace** to receive
outstanding-observer diagnostics. `observation.InfiniteTimeout` sends zero server
milliseconds and installs no helper deadline. Caller cancellation/deadline is an
error. Server timeout or expiration of the client grace produces a result with
`TimedOut() == true`; transport failures otherwise remain errors.

An unavailable append tail completes trivially, exposed by `Trivial()`. A
committed append with a nil observer surface returns `*observation.CannotWaitError`.
An unknown append outcome is an error, never trivial success. Processing success
is not a stronger promise about durable sink/checkpoint persistence. The kernel
also returns success when **no matching observers exist**. A successful wait is
not proof that an expected producer was registered, subscribed or ready; establish
producer readiness independently before appending when your workflow requires it.

## Failure boundaries and kernel limitations

Use `errors.As` for `OutcomeUnknownError` from either package. After a dispatched
mutation loses its reply, times out, returns malformed data or reports an execution
exception, the server may already have acted. Inspect state before making another
explicit request. Authorization/validation refusals retain `chronicle.EnvelopeError`;
context and gRPC status identities remain inspectable. No automatic mutation retry
is added. Injected connections must not independently configure unsafe retries.
`OutcomeUnknownError.Error()` prints only the operation and unknown-outcome text;
its wrapped cause remains available for deliberate inspection and may contain
sensitive server diagnostics.

Required message fields, IDs, mutation-outcome enums and contradictory completion
flags are validated; malformed collections fail atomically. Diagnostic enum values
are preserved even when newer than this client. Proto3 scalar defaults and
empty acknowledgement messages cannot establish more than their wire contract:
for example a default removal outcome represents `Removed`, and an empty partition
replay acknowledgement carries no completion evidence.

The pinned 19.268.1-development kernel supports the replay/job, failure-diagnostic
and blocked-versus-completed processing workflows above. Replay jobs can disappear
before a terminal snapshot is read. Observed against 19.32.3-development: kernel 19.32.3 fixes the
[reducer recovery](https://github.com/Cratis/Chronicle/issues/4540) and
[catch-up race](https://github.com/Cratis/Chronicle/issues/4548) defects that
19.29.4 had. Chronicle 19.254.0 also fixes the separate
[observer-wide catch-up defect](reactors.md#catch-up-across-partitions).
The SDK does not clear failures, append replacement events
or replay automatically to conceal them. See the per-feature
[parity map](parity.md#observer-and-job-administration).

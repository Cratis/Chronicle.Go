---
title: Connection lifecycle and readiness
description: Understand automatic connection recovery, registration outcomes and how to shut the Go client down within a bounded time so work is not lost.
---

With normal logical sessions, keep your client and store handles across transient outages. The client replaces failed connection generations, refreshes endpoint discovery and OAuth, and replays the frozen registrations before admitting writes through those handles. It does not replay application operations. [Clients without a logical session](#short-lived-clients-and-process-ownership) have different loss detection and replay limits.

## Connection versus registration

`NewClient` validates configuration without network I/O. With normal logical sessions, `Connect(ctx)` and `Dial(ctx, ...)` wait for compatibility preflight and the first acknowledged kernel heartbeat. With `WithSkipKeepAlive`, startup uses the protected probe described below instead of a heartbeat. Construction of a gRPC channel is not readiness.

`EventStore(ctx, name, ...)` ensures the store and namespace and registers event types before returning a cached handle. Cache keys include both store and namespace. Definitions are shared only within the same logical store and generation; namespace barriers remain separate. A failed creation can be retried without permanently poisoning its cache entry.

`Ready(ctx)` waits for connection health and required registration of the cached handles captured when called. A concurrently created store has its own barrier. `store.WaitForRegistration(ctx)` returns a `RegistrationOutcome` and an error, joining a pass or starting a new one after failure. Registration means sent, not that observers are subscribed and caught up. Projections are sent and applied: Chronicle 19.240.0 answers a projection registration once it has taken it in and applies it in the background, so the projections stage waits until the kernel reports it applied and fails with `ProjectionRegistrationNotAppliedError` if the kernel could not apply it. Applied still does not mean caught up; see [Wait for observers before the first append](../reactors.md#wait-for-observers-before-the-first-append) for a known upstream hazard. Registration success refers to that generation, not a promise that the connection cannot subsequently fail.

The projection stage polls by a content-derived registrant. A refused runtime
projection no longer blocks an unchanged baseline from registering. For a
runtime addition's own disposition, use the result's `Wait(ctx)`, not
`WaitForRegistration`, which may report success on a replacement snapshot. See
[runtime registration](../projections/runtime-registration.md#publication-and-acknowledgement).

For an `Unauthenticated` registration reply, the registration worker invalidates
the token once per rejected RPC, even if all callers stopped waiting. Custom
`TokenInvalidator` implementations must remain concurrency-safe and nonblocking.

An outcome contains:

- `Generation` and `Pass` (the pass number is local to that namespace barrier).
- `HasRun`, `Attempts`, and `IsSuccess()`; a zero outcome is not success.
- `Artifacts`: acknowledged store, namespace and event-type stages, including the failed stage.
- `Failure` and `RetryPending`; `RegistrationError` unwraps the underlying cause.

Event-type registration acknowledges a batch, not separate server verdicts for individual definitions. A registration acknowledgment does not establish that observers are caught up. A failed reactor Open can appear in the registration outcome while subscription retries continue; a later readiness call can observe recovery. Registry additions after `NewClient` are still excluded from its frozen snapshot.

## Connection hooks

Use `WithOnConnected(ConnectionHook)` and `WithOnDisconnected(ConnectionHook)` to
observe application connection transitions. These are notifications, not the SDK's
internal registration mechanism. A hook cannot reject a connection, and its
completion is never a readiness barrier.

For example, this function-body excerpt uses `context`, `fmt` and
`chronicle "github.com/cratis/chronicle.go"` imports:

```go
client, err := chronicle.NewClient(chronicle.WithOnConnected(func(_ context.Context, event chronicle.ConnectionEvent) {
    fmt.Printf("connected generation %d\n", event.Generation)
}))
if err != nil {
    panic(err)
}
defer func() { _ = client.Close() }()
// Call client.Connect(ctx) to start supervision and receive notifications.
```

| Contract | Behavior |
| --- | --- |
| Registration | Options accumulate in declaration order without deduplication. Nil hooks fail construction with `ErrInvalidConfiguration` before I/O. Hook collections freeze at `CaptureClient` and apply to every owned or borrowed generation. |
| Connected | The generation reached authenticated protocol readiness, the same point `Connect` returns. This does not prove artifact registration or observer attachment; use `WaitForRegistration` and `Ready` for their documented barriers. |
| Event | `ConnectionEvent` carries `Generation` (matching `RegistrationOutcome.Generation`), `ConnectionID`, selected `Address`, and `Err`. Connected has no error; Disconnected carries the termination cause. The cause is `ErrSessionLost`, wrapping the kernel status, when a reactor or reducer stream was rejected with `ClientIsNotConnected`: the kernel no longer knows the connection, so the client reconnects under a new `ConnectionID`. |
| Dispatch | One client-owned dispatcher orders Connected(N), Disconnected(N), Connected(N+1). Each event's hooks run concurrently and are joined before the next event. Hooks never run on the caller goroutine or under SDK locks. |
| Progress | Supervision, reconnect, RPCs and `Ready` never wait for hooks. A hook may call `Ready`, `EventStore` or `WaitForRegistration` without deadlocking dispatch. |
| Coalescing | If a generation ends before its Connected hooks start, both notifications are skipped. Its generation number is never reported; attempts that never become ready also leave gaps, so a gap alone does not prove coalescing. At most two events are pending. Every delivered Connected has exactly one Disconnected. |
| Cancellation | Connected uses the generation context, canceled on loss or client close. Disconnected uses the client lifetime context, which may already be canceled. |
| Failure | Panics are contained and their values discarded. `WithLogger` receives fixed operation `client`, stage `connected`/`disconnected`, category `panic` diagnostics without panic text. |
| Shutdown | Close and Shutdown pair delivered Connected events with Disconnected carrying `ErrClosed`. Both join running hooks. Hooks must not call Close or Shutdown themselves; use `CloseContext` to bound waiting for a hook that ignores cancellation. |
| Borrowed channel | Events describe logical sessions, not physical channel state; `Address` is empty. |
| Skipped session | With `WithSkipKeepAlive`, `ConnectionID` is empty and Disconnected occurs only on Close/Shutdown. There is no session stream to detect loss or drive reconnect. |

See the executable `ExampleWithOnConnected` and `ExampleWithOnDisconnected` in
[the connection examples](https://github.com/Cratis/Chronicle.Go/blob/main/example_connection_test.go).

## Short-lived clients and process ownership

`WithSkipKeepAlive` is an option for a short-lived producer or on-demand operation that needs no configured observer runtime. It omits the application Connect session, heartbeat acknowledgments and watchdog. HTTP/2 keepalive remains enabled. Startup still checks compatibility unless explicitly skipped and always calls the protected read-only `GetConnectedClients` probe; probe failures fail startup. Skipping compatibility does not enable decision reads.

The option rejects configured reactors, reducers **including passive reducers**, read-model reactors and an explicit `WithKeepAliveTimeout`. Runtime `RegisterReactor` and `RegisterReducer` also refuse additions before publication when the session is skipped. Keep observer ownership in a long-running process with normal logical sessions; registration sent is not observer subscription or catch-up. A transport reconnect by itself does not guarantee registration replay after a kernel restart. There is no logical ConnectionID or session-driven loss detection in this mode.

Reuse a client and its store handles for the lifetime of a process where practical, rather than constructing a client for every request. Bound each operation with its own context. The process that owns the client must close it when finished; see [shutdown and ownership](#shutdown-and-ownership) for cancellation, draining and borrowed-resource limits. A short-lived job can own and close its client, but must still inspect transport errors and append outcomes before reporting success. Do not retry an ambiguous append automatically.

For .NET callers, `ForShortLivedProcess` or `UseShortLivedProcess` with the default `Inline` registration mode maps to `WithSkipKeepAlive()` in Go. Compatibility checking and registration of supported artifacts remain enabled unless otherwise configured. Unlike .NET, which leaves client-hosted observers unregistered, Go rejects configured observers at construction. For the other .NET registration modes, see [choosing what a handle registers](#choose-what-a-handle-registers). Go has no serverless preset.

The [getting-started example](../clients/go/getting-started.md) demonstrates bounded append and cleanup with a **normal client**, including its keep-alive worker. It is not a runnable skipped-session function/job example. Do not infer cloud-host suitability, cold-start cost or a latency improvement from this option.

## Choose what a handle registers

A store handle registers everything in its registry by default. `WithRegistrationMode` changes the client's default, `WithStoreRegistrationMode` overrides it for one handle, and `EventStore.RegistrationMode()` reports the result. An unknown value returns `ErrInvalidConfiguration`.

| Mode | Sent to the kernel when the handle is opened and after a reconnect |
| --- | --- |
| `RegistrationInline` (default) | Store, namespace, event types, read models, constraints, projections, observers, external subscriptions and seeds |
| `RegistrationEventTypesOnly` | Store, namespace and the event types |
| `RegistrationAtDeployment` | No registration |

A common use of a second mode is a store that another application owns. Register your own store in full and only the event types in theirs:

```go
client, err := chronicle.NewClient(chronicle.WithRegistry(registry))
// ...
orders, err := client.EventStore(ctx, "orders")
// ...
shipping, err := client.EventStore(ctx, "shipping",
    chronicle.WithStoreRegistrationMode(chronicle.RegistrationEventTypesOnly))
```

`RegistrationEventTypesOnly` sends the **whole local event type catalog** of that handle's registry to the store, not just the types you append there. The store's owner must agree to that.

A handle in either restricted mode:

- runs **no reactors, reducers, read-model reactors or other observers** from the registry. It registers no external subscriptions and sends no seeds;
- refuses `RegisterConstraint`, `RegisterProjection`, `RegisterReactor` and `RegisterReducer` with `ErrUnsupported`. Use an Inline handle for them;
- runs no reducer streams, so `Watch` on a materialized reducer read model returns `readmodels.ErrInterrupted`.

Handles are cached per store, namespace and mode, so the same coordinates can have an Inline and a restricted handle. Branch and rehearsal handles keep the mode of the handle they came from. Other explicit calls are not blocked. A mode decides what is registered; it is **not an authorization boundary**.

`WithSkipKeepAlive` is independent of the mode and still rejects a registry with observers.

### Register at deployment

1. A deployment job opens an Inline handle with a registry that has the event types, read models, constraints and projections, but no observers or seeds.
2. The application then uses `RegistrationAtDeployment`.

The application relies on the job for everything it uses, including the store and namespace. The SDK does not check that the registration happened or matches the local types. Reactors and reducers do not run in the application: host them on an Inline handle in a long-running process.

Against the pinned kernel, `TestKernelRestrictedRegistrationModesUseDeployedDefinitions` appends an event in each restricted mode and reads the result of a projection that only the deployment registered. It also does so with `RegistrationAtDeployment` in a namespace the deployment never opened. Constraints registered by the deployment, and a reconnect in a restricted mode, have not been tested against a real kernel.

## Evict cached event stores

Call `client.EvictEventStores()` to clear all store/namespace lookup entries and
remove them from subsequent automatic registration passes. It returns an `error`
for an unprepared or closed client, using the existing `ClientStateError` and
`ErrNotPrepared`/`ErrClosed` identities. An empty prepared cache succeeds, including
before connection. There is no context argument: eviction performs no I/O,
callbacks, cancellation or joining.

The next `EventStore` lookup returns a different `*EventStore` for the same
coordinates. Existing handles still borrow the client and share its retained
coordinate resources with the new facade. Sequences, append subscriptions,
observer runs, unregister decisions and local reducer feeds are not duplicated
or closed. An already-resolved provider scope keeps its facade; a new scope uses
the new cache entry. Use client shutdown, not eviction, to stop owned work.

Eviction is **membership removal, not revocation**:

- Registration started by an acquisition, `Ready` or reconnect snapshot before
  eviction may finish afterward. An older completion cannot replace a newer
  cached facade.
- Later `Ready` and automatic reconnect/retry snapshots omit detached handles.
  `Ready` can therefore succeed with an empty cache without registering a
  retained handle's namespace.
- Explicit operations on an old handle can register the current generation;
  this does not put that handle back into the cache. Existing watches keep their
  independent lifetimes. A watch's own explicit registration can make a namespace
  ready without restoring cache membership.
- An already-ready identity manager stays ready on eviction alone. After a
  generation change, if its namespace has not been registered, rename returns
  `registration_not_ready` without starting registration. Explicitly call the
  retained store's `WaitForRegistration(ctx)` before retrying.

Cumulative projection definitions, uncertainty fences and decision evidence are
unchanged by eviction. Later projection publication still updates new
`ReadModels()` selections through detached handles and invalidates old guards;
previously issued readers keep their immutable snapshots.

Eviction does not delete server data or promise memory reclamation. The client
retains one resource owner per distinct store/namespace until shutdown, not one
per eviction. It does not promise uninterrupted delivery across generation loss:
interrupted watches still require explicit rewatching and reconciliation.

## Registration retries

`WithRegistrationRetry(RegistrationRetry{...})` replaces the complete policy. Defaults match C#'s five attempts and jittered exponential delay from two to thirty seconds. Go also bounds each attempt to thirty seconds. All fields must be positive, `InitialDelay` cannot exceed `MaximumDelay`, and `MaxAttempts` must be between one and 100.

Only idempotent registration stages retry, for unavailable/deadline/resource-exhausted/aborted transport failures. Caller cancellation stops the current pass and its waiter; it does not cancel the client. After exhaustion, a single generation-owned worker retries transient failures after `MaximumDelay`. Deterministic schema, authorization and validation failures are reported without a background retry loop. A later explicit registration wait can retry them. Previously acknowledged store-wide stages are not resent within that generation.

## Automatic recovery

One supervisor owns generation replacement. A generation has a fresh connection ID, compatibility verdict, keep-alive stream and registration barriers. On failure it cancels and joins the old receiver, registration worker and admitted RPCs before creating the replacement. Cached handles route to the new generation without retaining the old transport.

The heartbeat silence threshold defaults to five seconds; configure a positive duration with `WithKeepAliveTimeout`. Owned gRPC channels also send HTTP/2 pings after 60 seconds of inactivity with a 30-second timeout, matching C#. Transport pings do not replace the application heartbeat.

Transient reconnection uses cancellation-aware exponential backoff, nominally one to thirty seconds with downward jitter. There is no fixed attempt count: the single supervisor continues until recovery, a terminal failure or shutdown. Each attempt has the five-second default `WithConnectTimeout` budget, covering discovery, selection, authentication and handshake. Concurrent callers do not create competing retry loops.

Bad OAuth credentials, rejected authentication/authorization, unsupported compatibility RPCs, incompatible descriptors and malformed keep-alive identities fail closed. `Ready` returns the terminal cause; an explicit subsequent `Connect` starts a new attempt. This deliberately avoids C#'s blanket transport retries and its permissive compatibility failure fallback.

While there is no live connection generation, operations on cached store handles fail before dispatch with the latest recorded connection error (or a connection unavailable error if no cause has been recorded). They do not wait for reconnection. Once a live generation is installed, operations still wait for its required registration within the caller's context. Use `Ready(ctx)` or `store.WaitForRegistration(ctx)` to wait for recovery explicitly before making a new call with the same handle.

An already dispatched append interrupted by generation loss returns `OutcomeUnknownError`; it is never automatically retried. The kernel may have committed it even though the response was lost.

## Owned gRPC stats handlers

Use `WithGRPCStatsHandler(stats.Handler)` to instrument every SDK-owned gRPC
connection, including replacement generations after reconnect. The handler is
borrowed: the application owns its lifetime and any providers/exporters, and
Chronicle never closes them. The last handler option wins. A final nil (including
a typed nil) or any combination with `WithGRPCConnection` returns
`ErrInvalidConfiguration` before network I/O. Instrument borrowed channels when
constructing them in application code instead.

This is restricted configuration for trusted callbacks, not enforced safety for
arbitrary code. Callbacks must support concurrent use and return promptly.
`TagRPC` and `TagConn` must preserve cancellation, deadlines and required context
values. Do not call blocking client lifecycle methods such as `Close` from a
callback. A handler can still block or return an unsuitable context.

TLS verification, authentication/admission, message limits, endpoint selection
and retry policy remain unchanged. This option exposes neither arbitrary dial
options nor unary/stream interceptors, does not replay writes, and makes no
stronger outcome promises. The runnable
[OpenTelemetry gRPC recipe](../../recipes/otelgrpc/README.md) lives in a separate,
unpublished consumer module. It demonstrates application-owned provider/exporter
setup and ordered shutdown, with validating TLS and owned-reconnect tests.

## Shutdown and ownership

`Shutdown(ctx)` closes admission, lets admitted RPCs finish while the deadline permits, then cancels supervision/streams and joins owned work. It cannot drain an application operation that has not yet entered an RPC. For example, shutdown between a sequence's tail read and append rejects the later append before dispatch.

`Close()` immediately cancels and joins without a deadline. It retains its slice-1 signature. `CloseContext(ctx)` performs the same cancellation but bounds how long the caller waits. Repeated calls are safe; a later close can join cleanup after an earlier deadline expired.

A deadline or cancellation error means cleanup is still incomplete. Cleanup continues, and no new work is admitted. Go cannot forcibly terminate a token-source or resolver callback that ignores its context; honoring cancellation is part of those extension contracts. The SDK never holds its internal state locks while invoking them.

The client closes only its own gRPC and HTTP transports. Borrowed gRPC channels, custom load balancers and external token sources remain caller-owned, including after failure, replacement and shutdown. The caller is responsible for disabling ambiguous write retries on a borrowed channel.

[Configure endpoints and authentication](index.md) for the discovery, balancing and TLS options.

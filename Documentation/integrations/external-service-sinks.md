---
title: Store a read model in an external service
description: Declare write operations on an external HTTP or gRPC service and use it as the sink of a read model or reducer from Go, with replay, echo safety and the limits of the first cut.
---

An external service can be the **storage** of a read model or a reducer. Nothing is
materialized in Chronicle: the kernel computes the state, writes it to your service
through named operations, and reads it back through another one. The read model has the
shape your service expects. This is not a forwarder, and it is not a capture: a capture
turns changes in external data into events, a sink turns events into external state.

You declare two things: the **service** with its operations, and the **read model** that
names the service and the operations it uses. Both are plain declarations. The Go SDK
installs no HTTP client and no gRPC stub; the kernel makes the calls.

## Declare the service and its operations

Operations are part of the external service definition. Each has a name, a role (`upsert`,
`remove` or `read`) and the call to make. HTTP and gRPC have separate shapes, and the
compiler of the options refuses a mix, so a mistake fails in `Define` rather than at the kernel.

### HTTP

```go
err := store.ExternalServices().Register(ctx, "CustomersApi",
    externalservices.HTTP("https://customers.example.com"),
    externalservices.WithBearerToken(token),
    externalservices.AllowWrites(),
    externalservices.HTTPUpsert("PutCustomer", http.MethodPut, "/customers/{key}"),
    externalservices.HTTPRemove("DeleteCustomer", http.MethodDelete, "/customers/{key}", externalservices.WithoutBody()),
    externalservices.HTTPRead("GetCustomer", http.MethodGet, "/customers/{key}", externalservices.WithoutBody()))
```

- The method is `GET`, `PUT`, `POST`, `PATCH` or `DELETE`.
- The route is relative to the address of the service and must contain `{key}`, or a placeholder for a part of
  a composite key such as `{group}`, where the instance goes. The kernel URI-escapes the values. An absolute
  route is refused.
- The read model is the JSON request body unless `WithoutBody()` is given.
- `WithOperationHeader(key, value)` adds a header to one operation, on top of the headers of the service.
- On a read, `404` means there is no state yet. On a remove, `404` means the state is already gone.

#### Composite keys and several parts in a route

A resource addressed by several values uses a placeholder for each part of the composite key, in the path and in
the query string:

```go
externalservices.HTTPRead("GetMember", http.MethodGet, "/groups/{group}/members/{member}"),
externalservices.HTTPRemove("DeleteMember", http.MethodDelete, "/groups/{group}/members/{member}?force=true", externalservices.WithoutBody()),
```

#### Shaping the request and finding the instance

An operation can rename or leave out read model properties, add values, send a patch instead of the read model,
and say where in the response the instance is:

```go
externalservices.HTTPUpsert("PatchMember", http.MethodPatch, "/groups/{group}/members/{member}",
    externalservices.WithPatchBody(),
    externalservices.WithRenamedProperty("display_name", "DisplayName"),
    externalservices.WithOmittedProperty("Id"),
    externalservices.WithEnvironmentValue("password", "MEMBER_PASSWORD")),
externalservices.HTTPRead("ListMembers", http.MethodGet, "/groups/{group}/members",
    externalservices.WithResponsePath("items"),
    externalservices.WithResponseMatch("id", "{member}")),
```

`WithMergePatchBody()` sends a JSON Merge Patch and `WithBodyValue` adds a fixed value. `WithEnvironmentValue` names
an environment variable of the Chronicle server that the value is read from when the request is built, so a secret
is never stored in the registration or an event. A patch is computed from what differs between the state the
service holds and the desired state, over the top level properties.

### gRPC

```go
err := store.ExternalServices().Register(ctx, "Ledger",
    externalservices.GRPC("https://ledger.example.com"),
    externalservices.AllowWrites(),
    externalservices.GRPCUpsert("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.WithBodyField("account")),
    externalservices.GRPCRemove("DeleteAccount", "ledger.Accounts/Delete", "accountId"),
    externalservices.GRPCRead("GetAccount", "ledger.Accounts/Get", "accountId"))
```

- The method is a **unary** method, `package.Service/Method`. Streaming methods are not supported.
- The key field is required on every operation, `upsert` included: it names the field of the request
  message that carries the key.
- Without `WithBodyField` the read model is the request message. With it, the read model goes in that field.
- The kernel reads the message types through server reflection, or from a descriptor set you give the
  service (`WithDescriptorSet`, `WithDescriptorSetFile`).
- On a read, gRPC `NotFound` means there is no state yet.

### Permission

`AllowWrites()` is the per-service write permission. Without it the kernel refuses a read model
that names the service as its sink. The kernel's external-services destination policy applies to
writes as it does to reads. Operations on a service that is not HTTP or gRPC (a database service) are refused.

## Name the service as a sink

```go
model, err := chronicle.RegisterReadModel[Customer](registry,
    readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
        readmodels.WithRemoveOperation("DeleteCustomer")))
```

`WithExternalServiceSink(service, upsert, read, options...)` takes the names of the operations. Attach the
model to a projection or a reducer as usual; the sink works for both.

- **`read` is required.** The kernel compares the computed state with the state it reads back, and
  a reducer gets its previous state the same way. Registration is refused without it.
- **`WithRemoveOperation`** names the operation that removes state. Without it, a removal fails the
  partition with an explicit reason instead of leaving stale state.
- The sink type is `readmodels.ExternalService`. `Descriptor.ExternalServiceSink()` returns the service and operation names.
- Passive models, models that carry personal or protected data, and models that set a sink
  configuration are refused when declared, with `chronicle.ErrInvalidConfiguration`. The kernel
  refuses compliance-bearing read models too.
- `WithDefaultSinkType` never replaces an explicit external service sink.

## Replay

Replay is configured on the sink.

| Setting | Meaning |
| --- | --- |
| Default (`ReplayAllowed`) | The kernel may replay the observer. Every write is sent again with the **same idempotency key**, so a service that honours the key can ignore the repeat. While it replays, the state is folded from empty state and not read from the service. |
| `readmodels.DisallowReplay()` | The observer is **non-replayable**, for projections and reducers alike. The kernel refuses to begin or resume a replay of it. `Descriptor.Replayable()` reports `false`. |

Choose `DisallowReplay()` when the service cannot tolerate re-sent writes, or when its
state must never be rebuilt from history.

## Several services, in order

A model can be written to more than one service in a declared order, for a resource that depends on another.
Give `readmodels.ThenWriteToExternalService` once per further service, in the order they are written. A removal
goes the other way, the last service first, so the dependent resource is gone before the one it depends on. Every
service needs a read operation and can be named once. `Descriptor.ExternalServiceTargets()` reports them.

```go
readmodels.WithExternalServiceSink("Directory", "PutUser", "GetUser", readmodels.WithRemoveOperation("DeleteUser")),
readmodels.ThenWriteToExternalService(readmodels.ExternalServiceTarget{
    Service: "Groups", Upsert: "PutMembership", Read: "GetMembership", Remove: "DeleteMembership",
}),
```

## What every write carries

- `Idempotency-Key` (HTTP) or `idempotency-key` metadata (gRPC): a hash of the store, namespace,
  observer, key and input sequence number. It is identical on redelivery and on replay and distinct for each input event.
- `X-Correlation-Id` or `x-correlation-id` metadata: the correlation id of the event being processed.

## Echo safety

When the same service is also captured, a write can come back as an event. Three things end that loop:

1. The kernel writes **only when the computed state differs** from the state it reads back
   (read model properties only, normalized), so a change that returns through a capture converges and stops.
2. The causation of a polled capture names the external service and the route (`externalService`, `route`).
3. A circuit breaker parks the partition after 5 writes of one service and key within 5
   minutes, all caused by a capture of that same service.

A service that is both captured and written to also gets an informational diagnostic from Screenplay's binder.

## Reading these models from Go

`Get` of one instance by key goes to the kernel as for any model, but a kernel that holds no instances of the model
may refuse it (the Go SDK then reports `chronicle: read-model read failed`): read the state from the service. Reading a collection (`GetAll`),
`Watch` and materialized windows are **not available** for a model stored in an external service: the Go SDK
returns `chronicle.ErrUnsupported` before it calls the kernel, and the kernel does not list or observe
instances of an external service in this first cut.

## Kernel requirement

Registering a read model that names an external service as its sink needs a kernel that does not apply the
database provenance check to it. Chronicle 19.280.0 to 19.280.3 refuse the registration with `PermissionDenied`
("Access to the System event store requires administrator privileges"), whoever the caller is. The Go client's live
specs (`internal/integration/external_service*_test.go`) therefore run only with `CHRONICLE_INTEGRATION_EXTERNAL_SINKS=1`
against a kernel with the fix.

## Limits of the first cut

- No bulk or batched writes.
- No listing or observing of instances.
- No ETag or other optimistic concurrency on the service.
- Echo-breaker state is in memory per kernel silo.

## See also

- [Declare external services](index.md#declare-external-services)
- [Capture declarations](captures.md), the read side of external services
- [Read models](../read-models/index.md) and the [client default sink](../read-models/index.md#client-default-sink)
- [Reducers](../reducers.md) and [Projections](../projections/index.md)

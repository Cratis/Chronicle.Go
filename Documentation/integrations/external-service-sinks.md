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
    externalservices.HTTPPutUpsert("PutCustomer", "/customers/{key}"),
    externalservices.HTTPDeleteRemove("DeleteCustomer", "/customers/{key}", externalservices.WithoutBody()),
    externalservices.HTTPGetRead("GetCustomer", "/customers/{key}"))
```

There is one declaration per verb, so the verb and the [idempotency](#idempotent-operations) it implies are one decision:

| Role | Declarations |
| --- | --- |
| Upsert | `HTTPPutUpsert` (idempotent), `HTTPPostUpsert` and `HTTPPatchUpsert` (not idempotent unless stated) |
| Remove | `HTTPDeleteRemove` (idempotent), `HTTPPostRemove` (not idempotent unless stated) |
| Read | `HTTPGetRead` (no body), `HTTPPostRead` (a read is always safe to repeat) |

`HTTPUpsert`, `HTTPRemove` and `HTTPRead`, which take the method as an argument, keep working and follow the same rule:
what is not stated follows the verb. Each declaration takes the same options. Where the verb is not the whole story,
state it with `externalservices.Idempotent()` or `externalservices.NotIdempotent()`; the last one given wins, and a
read refuses both because it states nothing:

```go
externalservices.HTTPPostUpsert("CreateOrder", "/orders/{key}", externalservices.Idempotent()),
externalservices.HTTPDeleteRemove("CancelOrder", "/orders/{key}", externalservices.NotIdempotent()),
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
externalservices.HTTPGetRead("GetMember", "/groups/{group}/members/{member}"),
externalservices.HTTPDeleteRemove("DeleteMember", "/groups/{group}/members/{member}?force=true", externalservices.WithoutBody()),
```

#### Shaping the request and finding the instance

An operation can rename or leave out read model properties, add values, send a patch instead of the read model,
and say where in the response the instance is:

```go
externalservices.HTTPPatchUpsert("PatchMember", "/groups/{group}/members/{member}",
    externalservices.WithPatchBody(),
    externalservices.Idempotent(),
    externalservices.WithRenamedProperty("display_name", "DisplayName"),
    externalservices.WithOmittedProperty("Id"),
    externalservices.WithSecretValue("password", "member-password")),
externalservices.HTTPGetRead("ListMembers", "/groups/{group}/members",
    externalservices.WithResponsePath("items"),
    externalservices.WithResponseMatch("id", "{member}")),
```

`WithMergePatchBody()` sends a JSON Merge Patch and `WithBodyValue` adds a fixed value. A value that is a secret is
not given here: `WithSecretValue` names a [stored secret](#secrets-an-operation-uses) instead. A patch is computed from what differs between the state the
service holds and the desired state, over the top level properties, so sending it again changes nothing; that is why
the example states `Idempotent()`, as a `PATCH` is not idempotent by its verb.

#### Secrets an operation uses

An operation names the [stored secrets](../secrets.md) it uses, so a credential is neither in the registration nor in
an event. The kernel looks the value up when it builds the request:

```go
func registerOrdersApiWithSecrets(ctx context.Context, store *chronicle.EventStore, apiKey, clientSecret, customerID, customerToken string) error {
    // Store the secrets first: registering a service that names a secret that is not stored is refused.
    if err := store.Secrets().Set(ctx, "orders-api-key", apiKey, secrets.ScopeEventStore); err != nil {
        return err
    }
    if err := store.Secrets().Set(ctx, "orders-client-secret", clientSecret, secrets.ScopeEventStore); err != nil {
        return err
    }
    if err := store.Secrets().Set(ctx, "customer-"+customerID+"-token", customerToken, secrets.ScopeEventStore); err != nil {
        return err
    }
    return store.ExternalServices().Register(ctx, "OrdersApi",
        externalservices.HTTP("https://orders.example.com"),
        externalservices.AllowWrites(),
        externalservices.HTTPPutUpsert("PutOrder", "/orders/{key}",
            // The header value comes from the stored secret when the request is built.
            externalservices.WithSecretHeader("X-Api-Key", "orders-api-key"),
            // {key} is the key of the instance, so every order is written with its own customer's token.
            externalservices.WithSecretHeader("X-Customer-Token", "customer-{key}-token"),
            // A body property takes its value from a secret the same way.
            externalservices.WithSecretValue("client_secret", "orders-client-secret")),
        externalservices.HTTPDeleteRemove("DeleteOrder", "/orders/{key}",
            externalservices.WithoutBody(),
            externalservices.WithSecretHeader("X-Api-Key", "orders-api-key")))
}
```

- `WithSecretHeader(header, secretName)` sends a header with the value of a secret, and
  `WithSecretValue(serviceName, secretName)` adds a body property with it. Both are for HTTP operations; a gRPC
  operation cannot declare secrets.
- The secret name accepts `{key}`, or a placeholder for a part of a composite key, as in `customer-{key}-token`, so
  every instance can use its own secret. A narrower secret of the same name (namespace) wins over an event store
  one, and that over a global one.
- Registering a service that names a plain secret name that is not stored in a scope the event store sees is refused,
  naming the secret, so store it first. A name with a placeholder is checked when it is first used.
- A header or body property cannot have both a fixed value and a secret.
- **`WithEnvironmentValue` is removed.** The kernel no longer accepts the `{env:NAME}` value (it refuses a
  registration that carries one), so the Go option that wrote it is gone too. This client had it for two days; it
  needs a minor release while Go is v0.x. Store the value as a secret and use `WithSecretValue`.

Needs a Chronicle release with the secret store (19.283.0 or later).

### gRPC

```go
err := store.ExternalServices().Register(ctx, "Ledger",
    externalservices.GRPC("https://ledger.example.com"),
    externalservices.AllowWrites(),
    externalservices.GRPCUpsertWithIdempotency("PutAccount", "ledger.Accounts/Put", "accountId", externalservices.OperationIdempotent, externalservices.WithBodyField("account")),
    externalservices.GRPCRemoveWithIdempotency("DeleteAccount", "ledger.Accounts/Delete", "accountId", externalservices.OperationIdempotent),
    externalservices.GRPCRead("GetAccount", "ledger.Accounts/Get", "accountId"))
```

- The method is a **unary** method, `package.Service/Method`. Streaming methods are not supported.
- The key field is required on every operation, `upsert` included: it names the field of the request
  message that carries the key.
- Without `WithBodyField` the read model is the request message. With it, the read model goes in that field.
- The kernel reads the message types through server reflection, or from a descriptor set you give the
  service (`WithDescriptorSet`, `WithDescriptorSetFile`).
- On a read, gRPC `NotFound` means there is no state yet.
- A method has no verb to say whether repeating it is safe, so a gRPC write **states** it:
  `GRPCUpsertWithIdempotency` and `GRPCRemoveWithIdempotency` take `externalservices.OperationIdempotent` or
  `externalservices.OperationNotIdempotent`, and there is no default. `GRPCUpsert` and `GRPCRemove` are deprecated
  and still work, but an operation declared with them is treated as **not** idempotent, so a sink that uses it
  cannot be replayed.

### Idempotent operations

Replaying a read model into a service is only safe when sending a write again leaves the same result. That is a
property of the **operation**, so it is declared on each write operation (`upsert` and `remove`; a `read` is always
safe to repeat and states nothing).

| Operation | Idempotent when |
| --- | --- |
| HTTP, stated | `Idempotent()` or `NotIdempotent()` was given. What is stated always wins |
| HTTP, not stated | The verb is `GET`, `HEAD`, `OPTIONS`, `PUT` or `DELETE` (RFC 9110). `POST` and `PATCH` are not |
| gRPC, stated | The `externalservices.Idempotency` value passed |
| gRPC, not stated | Never: it is treated as not idempotent. The declarations ask you to state it |

Three things have similar names:

| | What it is | Who decides |
| --- | --- | --- |
| **Idempotent operation** | A statement about one write operation: repeating it leaves the same result | You, per operation, when you register the service |
| **Idempotency key** | The mechanism: the `Idempotency-Key` header (HTTP) or `idempotency-key` metadata (gRPC) Chronicle sends with every write, the same for the same write each time, so a service can recognize a repeat | Chronicle always sends it; the service chooses whether to honor it |
| **Replay policy** | Whether a sink may be replayed: derived, allowed or none | You, on the read model; it can only *narrow* what the operations allow |

Stating an operation idempotent says that the service honors the key, or that the write is naturally repeatable, such
as a `PUT` that replaces the whole resource. It does not change what Chronicle sends. A `POST` that creates a new
resource every time and ignores the key is not idempotent, however it is declared.

### Authorize with a managed identity

A service can be authorized with the managed or workload identity of the kernel, so no secret is stored for it:

```go
func registerManagedIdentityServices(ctx context.Context, store *chronicle.EventStore) error {
    // The Kernel acquires the token with its own identity, for the scope the operator approved.
    if err := store.ExternalServices().Register(ctx, "OrdersApi",
        externalservices.HTTP("https://orders.example.com"),
        externalservices.WithManagedIdentity("api://<orders-application-id>/.default")); err != nil {
        return err
    }

    // A user-assigned identity names its client id.
    return store.ExternalServices().Register(ctx, "BillingApi",
        externalservices.HTTP("https://billing.example.com"),
        externalservices.WithUserAssignedManagedIdentity("api://<billing-application-id>/.default", "<managed-identity-client-id>"))
}
```

The kernel acquires the token, and only for an identity, scope and host the operator approved in its
`ExternalServices:ManagedIdentity` configuration; a registration for anything else is refused. `WithManagedIdentity`
replaces other authorization on the service and is replaced by it (last one wins). Needs a Chronicle release with
managed identity for external services (19.283.0 or later).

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

Replay is a policy of the sink, and it can only **narrow** what the operations allow; it never widens it. Whether a
write can be repeated is declared on each write operation, see [Idempotent operations](#idempotent-operations).

| Setting | Meaning |
| --- | --- |
| Not stated (`ReplayDerived`, the default) | Replay is allowed when every write operation the sink uses, `Then` services included, is idempotent, and otherwise the observer is non-replayable. |
| `readmodels.AllowReplay()` (`ReplayAllowed`) | The kernel may replay the observer. Every write is sent again with the **same idempotency key**, so a service that honours the key can ignore the repeat. While it replays, the state is folded from empty state and not read from the service. **Refused** when the read model is registered if a write operation is not idempotent. |
| `readmodels.DisallowReplay()` (`ReplayDisallowed`) | The observer is **non-replayable**, for projections and reducers alike. The kernel refuses to begin or resume a replay of it. `Descriptor.Replayable()` reports `false`. |

`AllowReplay()` adds nothing the operations do not already allow; use it to make the intent explicit and have the
kernel check it. When it is refused, registering the read model fails with the kernel's message, which names the
operation: mark that operation idempotent if the service honors the key, or declare replay none with
`DisallowReplay()`. The error carries the gRPC status `FailedPrecondition` and its text is not rewritten. The
decision is made against the services as registered, so a service registered again with a changed operation changes
what the default derives.

`Descriptor.Replayable()` reports `false` only for `DisallowReplay()`. With the default, whether the observer can be
replayed depends on the operations as registered, which only the kernel knows.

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

Registering a read model that names an external service as its sink needs Chronicle 19.281.0 or later. Chronicle
19.281.0 to 19.280.3 refuse the registration with `PermissionDenied` ("Access to the System event store requires
administrator privileges"), because they applied the database provenance check to the external service. The Go
client's live specs (`internal/integration/external_service*_test.go`) run in the normal integration job against the
pinned 19.283.0 kernel.

Per-operation idempotency (`Idempotent()`, `NotIdempotent()`, `GRPCUpsertWithIdempotency`, `ReplayDerived`) needs Chronicle 19.283.0 or later,
the release that added the `Idempotency` field of an operation and the `Derived` replay value. A kernel without
it does not know the field or the `Derived` value and does not refuse replay over a write that is not idempotent.
This client sends `Derived` unless you state `AllowReplay()` or `DisallowReplay()`, so against an older kernel state the
replay policy explicitly.

Stored secrets, `WithSecretHeader`, `WithSecretValue` and managed identity need the Chronicle release that added the
secret store and managed identity for external services (19.283.0 or later). Credentials of an external service are
encrypted at rest by the kernel with its encryption certificate; the client sends them as before and reads nothing
back, so nothing changes in how you register a service.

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

---
title: Secrets
description: Store secrets in the Chronicle kernel from Go, write only, and name them in external service operations instead of putting values in a registration.
---

The kernel keeps a **write-only secret store**. A secret is set by name and scope, replaced by setting it again, listed by
name and removed; **no call returns a value**. An external service operation names the secrets it uses
(`externalservices.WithSecretHeader`, `externalservices.WithSecretValue`) and the kernel looks the value up when it builds
the request, so a credential is not in a registration, an event or a log. Values are encrypted by the kernel at rest, with
its encryption certificate, and this client never logs or formats one.

`store.Secrets()` returns a `*secrets.Service`:

```go
func manageSecrets(ctx context.Context, store *chronicle.EventStore, apiKey, tenantAPIKey, token string) error {
    // A secret of the event store: every namespace of it sees the secret.
    if err := store.Secrets().Set(ctx, "orders-api-key", apiKey, secrets.ScopeEventStore); err != nil {
        return err
    }

    // A secret of one namespace, the namespace of the event store the client uses, takes precedence over one of the event store.
    if err := store.Secrets().Set(ctx, "orders-api-key", tenantAPIKey, secrets.ScopeNamespace); err != nil {
        return err
    }

    // A global secret is visible to every event store, so only an administrator can set it.
    if err := store.Secrets().Set(ctx, "shared-webhook-token", token, secrets.ScopeGlobal); err != nil {
        return err
    }

    // Only names and scopes come back; there is no way to read a value.
    listed, err := store.Secrets().List(ctx)
    if err != nil {
        return err
    }
    for _, secret := range listed {
        fmt.Printf("%s (%s)\n", secret.Name, secret.Scope)
    }

    removed, err := store.Secrets().Remove(ctx, "orders-api-key", secrets.ScopeNamespace)
    _ = removed
    return err
}
```

| Scope | Seen by | Notes |
| --- | --- | --- |
| `secrets.ScopeEventStore` (the zero value) | Every namespace of the event store | The default choice |
| `secrets.ScopeNamespace` | The namespace the client uses (`EventStore.Namespace`) | Takes precedence over the event store |
| `secrets.ScopeGlobal` | Every event store | Only an administrator can set or remove it |

Where several scopes hold the same name, the narrowest wins: namespace, then event store, then global.

- `Set(ctx, name, value, scope)` replaces a secret of the same name and scope. A name is 1 to 200 letters, digits and
  `_ . - @ :` or space, and a value 1 to 65536 characters. The kernel refuses anything else without repeating the value.
- `Remove(ctx, name, scope)` reports whether the secret existed.
- `List(ctx)` returns `secrets.Description` values (name, scope, namespace, modified time) for every secret the event
  store sees, and nothing else.
- Setting or removing needs permission on the event store (and namespace); global secrets need the administrator
  permission when the kernel enforces it.

For how an operation uses them see [Secrets an operation uses](integrations/external-service-sinks.md#secrets-an-operation-uses).
Needs a Chronicle release with the secret store (19.283.0 or later); an older kernel answers `Unimplemented`, which the
calls return as an error.

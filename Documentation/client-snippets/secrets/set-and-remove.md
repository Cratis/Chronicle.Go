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

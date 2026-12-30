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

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

```go
func registerCustomersApi(ctx context.Context, store *chronicle.EventStore, token string) error {
    return store.ExternalServices().Register(ctx, "CustomersApi",
        externalservices.HTTP("https://customers.example.com"),
        externalservices.WithBearerToken(token),
        externalservices.AllowWrites(),
        externalservices.HTTPPutUpsert("PutCustomer", "/customers/{key}"),
        externalservices.HTTPDeleteRemove("DeleteCustomer", "/customers/{key}", externalservices.WithoutBody()),
        externalservices.HTTPGetRead("GetCustomer", "/customers/{key}"))
}
```

```go
func registerCustomersApi(ctx context.Context, store *chronicle.EventStore, token string) error {
    return store.ExternalServices().Register(ctx, "CustomersApi",
        externalservices.HTTP("https://customers.example.com"),
        externalservices.WithBearerToken(token),
        externalservices.AllowWrites(),
        externalservices.HTTPUpsert("PutCustomer", http.MethodPut, "/customers/{key}"),
        externalservices.HTTPRemove("DeleteCustomer", http.MethodDelete, "/customers/{key}", externalservices.WithoutBody()),
        externalservices.HTTPRead("GetCustomer", http.MethodGet, "/customers/{key}", externalservices.WithoutBody()))
}
```

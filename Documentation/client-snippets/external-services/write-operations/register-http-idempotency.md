```go
func registerOrdersApi(ctx context.Context, store *chronicle.EventStore) error {
    return store.ExternalServices().Register(ctx, "OrdersApi",
        externalservices.HTTP("https://orders.example.com"),
        externalservices.AllowWrites(),

        // A POST is not idempotent by its verb; the service honors the Idempotency-Key header, so say so.
        externalservices.HTTPPostUpsert("CreateOrder", "/orders/{key}", externalservices.Idempotent()),

        // A DELETE is idempotent by its verb; this service appends to an audit trail, so it is not.
        externalservices.HTTPDeleteRemove("CancelOrder", "/orders/{key}", externalservices.NotIdempotent()),
        externalservices.HTTPGetRead("GetOrder", "/orders/{key}"))
}
```

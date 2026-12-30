```go
func declareReplayableCustomerSink(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterReadModel[customerRecord](registry,
        readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
            readmodels.WithRemoveOperation("DeleteCustomer"),
            readmodels.AllowReplay()))
    return err
}
```

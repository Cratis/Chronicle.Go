```go
func declareNonReplayableCustomerSink(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterReadModel[customerRecord](registry,
        readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
            readmodels.WithRemoveOperation("DeleteCustomer"),
            readmodels.DisallowReplay()))
    return err
}
```

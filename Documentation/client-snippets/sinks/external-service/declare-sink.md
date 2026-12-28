```go
func declareCustomerSink(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterReadModel[customerRecord](registry,
        readmodels.WithExternalServiceSink("CustomersApi", "PutCustomer", "GetCustomer",
            readmodels.WithRemoveOperation("DeleteCustomer")))
    return err
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CrudComparisonCustomerRegistered struct {
    Name    string `json:"name"`
    Address string `json:"address"`
}

type CrudComparisonAddressChanged struct {
    Address string `json:"address"`
}

func registerCrudComparisonEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CrudComparisonCustomerRegistered](registry, events.WithID("crud-comparison-customer-registered")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CrudComparisonAddressChanged](registry, events.WithID("crud-comparison-address-changed"))
    return err
}
```

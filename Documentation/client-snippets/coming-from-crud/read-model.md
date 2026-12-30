```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type CrudComparisonCustomerRegistered struct {
    Name    string `json:"name"`
    Address string `json:"address"`
}

type CrudComparisonAddressChanged struct {
    Address string `json:"address"`
}

type CrudComparisonCustomerCard struct {
    ID             string `json:"id" chronicle:"key"`
    Name           string `json:"name" chronicle:"set(CrudComparisonCustomerRegistered)"`
    Address        string `json:"address" chronicle:"set(CrudComparisonCustomerRegistered);set(CrudComparisonAddressChanged)"`
    TimesRelocated int32  `json:"timesRelocated" chronicle:"count(CrudComparisonAddressChanged)"`
}

func registerCrudComparisonCustomerCard(registry *chronicle.Registry) (readmodels.Model[CrudComparisonCustomerCard], error) {
    if _, err := chronicle.RegisterEvent[CrudComparisonCustomerRegistered](registry, events.WithID("crud-comparison-customer-registered")); err != nil {
        return readmodels.Model[CrudComparisonCustomerCard]{}, err
    }
    if _, err := chronicle.RegisterEvent[CrudComparisonAddressChanged](registry, events.WithID("crud-comparison-address-changed")); err != nil {
        return readmodels.Model[CrudComparisonCustomerCard]{}, err
    }
    return chronicle.RegisterReadModel[CrudComparisonCustomerCard](registry)
}
```

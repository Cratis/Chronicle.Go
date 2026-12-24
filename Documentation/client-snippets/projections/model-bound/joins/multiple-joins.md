```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbJ4OrderPlaced struct {
    CustomerID string `json:"customerId"`
}

type MbJ4CustomerCreated struct {
    Name string `json:"name"`
}

type MbJ4CustomerUpdated struct {
    Email string `json:"email"`
}

type MbJ4ShippingAddressSet struct {
    Address string `json:"address"`
}

type MbJ4EnrichedOrder struct {
    OrderID         string `json:"orderId" chronicle:"key"`
    CustomerID      string `json:"customerId" chronicle:"set(MbJ4OrderPlaced,from=customerId)"`
    CustomerName    string `json:"customerName" chronicle:"join(MbJ4CustomerCreated,on=customerId,from=name)"`
    CustomerEmail   string `json:"customerEmail" chronicle:"join(MbJ4CustomerUpdated,on=customerId,from=email)"`
    ShippingAddress string `json:"shippingAddress" chronicle:"join(MbJ4ShippingAddressSet,on=orderId,from=address)"`
}

func registerMbJ4EnrichedOrder(registry *chronicle.Registry) (readmodels.Model[MbJ4EnrichedOrder], error) {
    _, err := chronicle.RegisterEvent[MbJ4OrderPlaced](registry, events.WithID("mb-j4-order-placed"))
    if err != nil {
        return readmodels.Model[MbJ4EnrichedOrder]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ4CustomerCreated](registry, events.WithID("mb-j4-customer-created"))
    if err != nil {
        return readmodels.Model[MbJ4EnrichedOrder]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ4CustomerUpdated](registry, events.WithID("mb-j4-customer-updated"))
    if err != nil {
        return readmodels.Model[MbJ4EnrichedOrder]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ4ShippingAddressSet](registry, events.WithID("mb-j4-shipping-address-set"))
    if err != nil {
        return readmodels.Model[MbJ4EnrichedOrder]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbJ4EnrichedOrder](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

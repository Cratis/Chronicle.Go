```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type FlBShipmentSent struct {
    ShippingCost float64 `json:"shippingCost"`
}

type FlBShippingTotals struct {
    ID        string  `json:"id" chronicle:"key"`
    Count     int32   `json:"count"`
    TotalCost float64 `json:"totalCost"`
}

type flBShippingTotalsReducer struct{}

func (flBShippingTotalsReducer) ShipmentSent(event FlBShipmentSent, cur *FlBShippingTotals, ec events.Context) *FlBShippingTotals {
    next := FlBShippingTotals{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Count++
    next.TotalCost += event.ShippingCost
    return &next
}

func registerFlBShippingTotals(registry *chronicle.Registry) (readmodels.Model[FlBShippingTotals], error) {
    if _, err := chronicle.RegisterEvent[FlBShipmentSent](registry, events.WithID("fl-b-shipment-sent")); err != nil {
        return readmodels.Model[FlBShippingTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[FlBShippingTotals](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[flBShippingTotalsReducer](registry, model, func() flBShippingTotalsReducer { return flBShippingTotalsReducer{} },
        reducers.WithEventStreamType("shipping"))
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EfRtShipmentSent struct {
    ShippingCost float64 `json:"shippingCost"`
}

type EfRtShippingTotals struct {
    ID           string  `json:"id" chronicle:"key"`
    ShippingCost float64 `json:"shippingCost"`
}

type efRtShippingTotalsReducer struct{}

func (efRtShippingTotalsReducer) ShipmentSent(event EfRtShipmentSent, cur *EfRtShippingTotals, ec events.Context) *EfRtShippingTotals {
    next := EfRtShippingTotals{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.ShippingCost += event.ShippingCost
    return &next
}

func registerEfRtShippingTotals(registry *chronicle.Registry) (readmodels.Model[EfRtShippingTotals], error) {
    if _, err := chronicle.RegisterEvent[EfRtShipmentSent](registry, events.WithID("ef-rt-shipment-sent")); err != nil {
        return readmodels.Model[EfRtShippingTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[EfRtShippingTotals](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[efRtShippingTotalsReducer](registry, model, func() efRtShippingTotalsReducer { return efRtShippingTotalsReducer{} },
        reducers.WithEventStreamType("shipping"))
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type FlDCombineOrderPlaced struct {
    TotalAmount float64 `json:"totalAmount"`
}

type FlDPremiumFulfillmentTotals struct {
    ID    string  `json:"id" chronicle:"key"`
    Count int32   `json:"count"`
    Total float64 `json:"total"`
}

type flDPremiumFulfillmentTotalsReducer struct{}

func (flDPremiumFulfillmentTotalsReducer) CombineOrderPlaced(event FlDCombineOrderPlaced, cur *FlDPremiumFulfillmentTotals, ec events.Context) *FlDPremiumFulfillmentTotals {
    next := FlDPremiumFulfillmentTotals{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Count++
    next.Total += event.TotalAmount
    return &next
}

func registerFlDPremiumFulfillmentTotals(registry *chronicle.Registry) (readmodels.Model[FlDPremiumFulfillmentTotals], error) {
    if _, err := chronicle.RegisterEvent[FlDCombineOrderPlaced](registry, events.WithID("fl-d-combine-order-placed")); err != nil {
        return readmodels.Model[FlDPremiumFulfillmentTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[FlDPremiumFulfillmentTotals](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[flDPremiumFulfillmentTotalsReducer](registry, model, func() flDPremiumFulfillmentTotalsReducer { return flDPremiumFulfillmentTotalsReducer{} },
        reducers.WithEventTagFilter("premium"),
        reducers.WithEventSourceType("order"),
        reducers.WithEventStreamType("fulfillment"))
}
```

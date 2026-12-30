```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type ReducersGettingStartedAttributeOrderPlaced struct {
    OrderID string `json:"orderId"`
}

type ReducersGettingStartedAttributeOrderSummary struct {
    ID      string `json:"id" chronicle:"key"`
    OrderID string `json:"orderId"`
}

type ReducersGettingStartedAttributeOrderSummaryReducer struct{}

func (ReducersGettingStartedAttributeOrderSummaryReducer) Placed(event ReducersGettingStartedAttributeOrderPlaced, _ *ReducersGettingStartedAttributeOrderSummary, ec events.Context) *ReducersGettingStartedAttributeOrderSummary {
    return &ReducersGettingStartedAttributeOrderSummary{ID: string(ec.SourceID), OrderID: event.OrderID}
}

func registerOrderSummaryReducer(registry *chronicle.Registry) (readmodels.Model[ReducersGettingStartedAttributeOrderSummary], error) {
    if _, err := chronicle.RegisterEvent[ReducersGettingStartedAttributeOrderPlaced](registry, events.WithID("reducers-getting-started-attribute-order-placed")); err != nil {
        return readmodels.Model[ReducersGettingStartedAttributeOrderSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[ReducersGettingStartedAttributeOrderSummary](registry)
    if err != nil {
        return model, err
    }
    // The identity and the event sequence are options of the registration.
    return model, chronicle.RegisterReducer[ReducersGettingStartedAttributeOrderSummaryReducer](registry, model, func() ReducersGettingStartedAttributeOrderSummaryReducer { return ReducersGettingStartedAttributeOrderSummaryReducer{} },
        reducers.WithID("order-summary"),
        reducers.WithEventSequence("order-events"))
}
```

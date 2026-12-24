```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type FlCByTagOrderPlaced struct {
    TotalAmount float64 `json:"totalAmount"`
}

type FlCPriorityOrderTotals struct {
    ID    string  `json:"id" chronicle:"key"`
    Count int32   `json:"count"`
    Total float64 `json:"total"`
}

type flCPriorityOrderTotalsReducer struct{}

func (flCPriorityOrderTotalsReducer) ByTagOrderPlaced(event FlCByTagOrderPlaced, cur *FlCPriorityOrderTotals, ec events.Context) *FlCPriorityOrderTotals {
    next := FlCPriorityOrderTotals{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Count++
    next.Total += event.TotalAmount
    return &next
}

func registerFlCPriorityOrderTotals(registry *chronicle.Registry) (readmodels.Model[FlCPriorityOrderTotals], error) {
    if _, err := chronicle.RegisterEvent[FlCByTagOrderPlaced](registry, events.WithID("fl-c-by-tag-order-placed")); err != nil {
        return readmodels.Model[FlCPriorityOrderTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[FlCPriorityOrderTotals](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[flCPriorityOrderTotalsReducer](registry, model, func() flCPriorityOrderTotalsReducer { return flCPriorityOrderTotalsReducer{} },
        reducers.WithEventTagFilter("priority"))
}
```

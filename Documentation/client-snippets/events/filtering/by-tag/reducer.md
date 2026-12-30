```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EfRgOrderPlaced struct {
    TotalAmount float64 `json:"totalAmount"`
}

type EfRgPriorityOrderTotals struct {
    ID          string  `json:"id" chronicle:"key"`
    TotalAmount float64 `json:"totalAmount"`
}

type efRgPriorityOrderTotalsReducer struct{}

func (efRgPriorityOrderTotalsReducer) OrderPlaced(event EfRgOrderPlaced, cur *EfRgPriorityOrderTotals, ec events.Context) *EfRgPriorityOrderTotals {
    next := EfRgPriorityOrderTotals{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.TotalAmount += event.TotalAmount
    return &next
}

func registerEfRgPriorityOrderTotals(registry *chronicle.Registry) (readmodels.Model[EfRgPriorityOrderTotals], error) {
    if _, err := chronicle.RegisterEvent[EfRgOrderPlaced](registry, events.WithID("ef-rg-order-placed")); err != nil {
        return readmodels.Model[EfRgPriorityOrderTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[EfRgPriorityOrderTotals](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[efRgPriorityOrderTotalsReducer](registry, model, func() efRgPriorityOrderTotalsReducer { return efRgPriorityOrderTotalsReducer{} },
        reducers.WithEventTagFilter("priority"))
}
```

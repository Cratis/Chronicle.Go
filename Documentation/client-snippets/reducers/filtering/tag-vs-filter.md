```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type FlFTagVsFilterOrderPlaced struct {
    TotalAmount float64 `json:"totalAmount"`
}

type FlFLabeledTotals struct {
    ID    string  `json:"id" chronicle:"key"`
    Count int32   `json:"count"`
    Total float64 `json:"total"`
}

type flFLabeledTotalsReducer struct{}

func (flFLabeledTotalsReducer) TagVsFilterOrderPlaced(event FlFTagVsFilterOrderPlaced, cur *FlFLabeledTotals, ec events.Context) *FlFLabeledTotals {
    next := FlFLabeledTotals{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Count++
    next.Total += event.TotalAmount
    return &next
}

func registerFlFLabeledTotals(registry *chronicle.Registry) (readmodels.Model[FlFLabeledTotals], error) {
    if _, err := chronicle.RegisterEvent[FlFTagVsFilterOrderPlaced](registry, events.WithID("fl-f-tag-vs-filter-order-placed")); err != nil {
        return readmodels.Model[FlFLabeledTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[FlFLabeledTotals](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[flFLabeledTotalsReducer](registry, model, func() flFLabeledTotalsReducer { return flFLabeledTotalsReducer{} },
        // These labels appear on the reducer definition; they do not affect dispatch.
        reducers.WithTags("reporting", "premium"),
        // These filter which events are dispatched to the reducer.
        reducers.WithEventTagFilter("premium"),
        reducers.WithEventSourceType("order"))
}
```

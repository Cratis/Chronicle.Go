```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type FlEMultiTagOrderPlaced struct {
    TotalAmount float64 `json:"totalAmount"`
}

type FlEFastTrackOrderTotals struct {
    ID    string `json:"id" chronicle:"key"`
    Count int32  `json:"count"`
}

type flEFastTrackOrderTotalsReducer struct{}

func (flEFastTrackOrderTotalsReducer) MultiTagOrderPlaced(_ FlEMultiTagOrderPlaced, cur *FlEFastTrackOrderTotals, ec events.Context) *FlEFastTrackOrderTotals {
    next := FlEFastTrackOrderTotals{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Count++
    return &next
}

func registerFlEFastTrackOrderTotals(registry *chronicle.Registry) (readmodels.Model[FlEFastTrackOrderTotals], error) {
    if _, err := chronicle.RegisterEvent[FlEMultiTagOrderPlaced](registry, events.WithID("fl-e-multi-tag-order-placed")); err != nil {
        return readmodels.Model[FlEFastTrackOrderTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[FlEFastTrackOrderTotals](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[flEFastTrackOrderTotalsReducer](registry, model, func() flEFastTrackOrderTotalsReducer { return flEFastTrackOrderTotalsReducer{} },
        reducers.WithEventTagFilter("priority", "express"))
}
```

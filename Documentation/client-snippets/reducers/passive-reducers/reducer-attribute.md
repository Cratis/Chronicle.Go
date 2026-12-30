```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type PrADataRecorded struct {
    Value float64 `json:"value"`
}

type PrAAnalytics struct {
    ID          string    `json:"id" chronicle:"key"`
    RecordCount int32     `json:"recordCount"`
    TotalValue  float64   `json:"totalValue"`
    LastUpdated time.Time `json:"lastUpdated"`
}

type prAAnalyticsReducer struct{}

func (prAAnalyticsReducer) Apply(event PrADataRecorded, current *PrAAnalytics, ec events.Context) *PrAAnalytics {
    next := PrAAnalytics{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.RecordCount++
    next.TotalValue += event.Value
    next.LastUpdated = ec.Occurred
    return &next
}

func registerPrAAnalytics(registry *chronicle.Registry) (readmodels.Model[PrAAnalytics], error) {
    if _, err := chronicle.RegisterEvent[PrADataRecorded](registry, events.WithID("pr-a-data-recorded")); err != nil {
        return readmodels.Model[PrAAnalytics]{}, err
    }
    model, err := chronicle.RegisterReadModel[PrAAnalytics](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[prAAnalyticsReducer](registry, model, func() prAAnalyticsReducer { return prAAnalyticsReducer{} },
        reducers.WithID("temporary-analytics"),
        reducers.WithActive(false))
}
```

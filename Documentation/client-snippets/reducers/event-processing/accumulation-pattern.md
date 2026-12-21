```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EpMetricRecorded struct {
    Value float64 `json:"value"`
}

type EpStatistics struct {
    ID      string  `json:"id" chronicle:"key"`
    Sum     float64 `json:"sum"`
    Count   int32   `json:"count"`
    Average float64 `json:"average"`
}

func registerEpStatisticsReducer(registry *chronicle.Registry) (readmodels.Model[EpStatistics], error) {
    if _, err := chronicle.RegisterEvent[EpMetricRecorded](registry, events.WithID("ep-metric-recorded")); err != nil {
        return readmodels.Model[EpStatistics]{}, err
    }
    m, err := chronicle.RegisterReadModel[EpStatistics](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep-statistics", []reducers.Handler{
        reducers.On(func(_ context.Context, event EpMetricRecorded, cur *EpStatistics, ec events.Context) (*EpStatistics, error) {
            next := EpStatistics{ID: string(ec.SourceID)}
            if cur != nil {
                next = *cur
            }
            next.Sum += event.Value
            next.Count++
            next.Average = next.Sum / float64(next.Count)
            return &next, nil
        }),
    })
    return m, err
}
```

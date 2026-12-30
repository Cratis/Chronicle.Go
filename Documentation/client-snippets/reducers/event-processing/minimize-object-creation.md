```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type Ep6MinimalMetricRecorded struct {
    Value float64 `json:"value"`
}

type Ep6MinimalStats struct {
    ID    string  `json:"id" chronicle:"key"`
    Count int32   `json:"count"`
    Sum   float64 `json:"sum"`
}

func registerEp6MinimalStatsReducer(registry *chronicle.Registry) (readmodels.Model[Ep6MinimalStats], error) {
    if _, err := chronicle.RegisterEvent[Ep6MinimalMetricRecorded](registry, events.WithID("ep6-minimal-metric-recorded")); err != nil {
        return readmodels.Model[Ep6MinimalStats]{}, err
    }
    m, err := chronicle.RegisterReadModel[Ep6MinimalStats](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep6-minimal-stats", []reducers.Handler{
        reducers.On(func(_ context.Context, event Ep6MinimalMetricRecorded, cur *Ep6MinimalStats, ec events.Context) (*Ep6MinimalStats, error) {
            if cur == nil {
                return &Ep6MinimalStats{ID: string(ec.SourceID), Count: 1, Sum: event.Value}, nil
            }
            // A copy of the struct is cheap; only the fields that change are touched.
            next := *cur
            next.Count++
            next.Sum += event.Value
            return &next, nil
        }),
    })
    return m, err
}
```

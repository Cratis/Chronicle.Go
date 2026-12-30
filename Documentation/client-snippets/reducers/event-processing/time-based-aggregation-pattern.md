```go
import (
    "maps"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EpBHourlyMetricRecorded struct {
    Value float64 `json:"value"`
}

type EpBHourlyMetrics struct {
    ID            string            `json:"id" chronicle:"key"`
    MetricsByHour map[int32]float64 `json:"metricsByHour"`
}

func registerEpBHourlyMetricsReducer(registry *chronicle.Registry) (readmodels.Model[EpBHourlyMetrics], error) {
    if _, err := chronicle.RegisterEvent[EpBHourlyMetricRecorded](registry, events.WithID("ep-b-hourly-metric-recorded")); err != nil {
        return readmodels.Model[EpBHourlyMetrics]{}, err
    }
    m, err := chronicle.RegisterReadModel[EpBHourlyMetrics](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep-b-hourly-metrics", []reducers.Handler{
        reducers.On(func(_ context.Context, event EpBHourlyMetricRecorded, cur *EpBHourlyMetrics, ec events.Context) (*EpBHourlyMetrics, error) {
            next := EpBHourlyMetrics{ID: string(ec.SourceID), MetricsByHour: map[int32]float64{}}
            if cur != nil {
                maps.Copy(next.MetricsByHour, cur.MetricsByHour)
            }
            next.MetricsByHour[int32(ec.Occurred.Hour())] += event.Value
            return &next, nil
        }),
    })
    return m, err
}
```

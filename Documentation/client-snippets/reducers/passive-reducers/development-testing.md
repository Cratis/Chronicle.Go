```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type PrBExperimentalSample struct {
    Value float64 `json:"value"`
}

type PrBExperimentalMetrics struct {
    ID          string `json:"id" chronicle:"key"`
    SampleCount int32  `json:"sampleCount"`
}

type prBExperimentalMetricsReducer struct{}

func (prBExperimentalMetricsReducer) Apply(event PrBExperimentalSample, current *PrBExperimentalMetrics, ec events.Context) *PrBExperimentalMetrics {
    next := PrBExperimentalMetrics{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.SampleCount++
    return &next
}

func registerPrBExperimentalMetrics(registry *chronicle.Registry) (readmodels.Model[PrBExperimentalMetrics], error) {
    if _, err := chronicle.RegisterEvent[PrBExperimentalSample](registry, events.WithID("pr-b-experimental-sample")); err != nil {
        return readmodels.Model[PrBExperimentalMetrics]{}, err
    }
    model, err := chronicle.RegisterReadModel[PrBExperimentalMetrics](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[prBExperimentalMetricsReducer](registry, model, func() prBExperimentalMetricsReducer { return prBExperimentalMetricsReducer{} },
        reducers.WithID("experimental-metrics"),
        reducers.WithActive(false))
}
```

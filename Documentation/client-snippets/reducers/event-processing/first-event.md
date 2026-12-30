```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type Ep4DataRecorded struct {
    Value float64 `json:"value"`
}

type Ep4Analytics struct {
    ID             string    `json:"id" chronicle:"key"`
    EventCount     int32     `json:"eventCount"`
    FirstEventTime time.Time `json:"firstEventTime"`
    LastEventTime  time.Time `json:"lastEventTime"`
    TotalValue     float64   `json:"totalValue"`
}

func registerEp4AnalyticsReducer(registry *chronicle.Registry) (readmodels.Model[Ep4Analytics], error) {
    if _, err := chronicle.RegisterEvent[Ep4DataRecorded](registry, events.WithID("ep4-data-recorded")); err != nil {
        return readmodels.Model[Ep4Analytics]{}, err
    }
    m, err := chronicle.RegisterReadModel[Ep4Analytics](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep4-analytics", []reducers.Handler{
        reducers.On(func(_ context.Context, event Ep4DataRecorded, cur *Ep4Analytics, ec events.Context) (*Ep4Analytics, error) {
            if cur == nil {
                // First event: initialize state.
                return &Ep4Analytics{ID: string(ec.SourceID), EventCount: 1, FirstEventTime: ec.Occurred, LastEventTime: ec.Occurred, TotalValue: event.Value}, nil
            }
            // Update existing state.
            next := *cur
            next.EventCount++
            next.LastEventTime = ec.Occurred
            next.TotalValue += event.Value
            return &next, nil
        }),
    })
    return m, err
}
```

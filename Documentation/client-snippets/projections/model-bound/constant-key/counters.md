```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCK2OrderPlacedForMetrics struct{}

type MbCK2UserLoggedIn struct{}

type MbCK2UserLoggedOut struct{}

type MbCK2ErrorOccurred struct{}

type MbCK2SystemMetrics struct {
    ID             string `json:"id" chronicle:"key"`
    TotalOrders    int32  `json:"totalOrders" chronicle:"count(MbCK2OrderPlacedForMetrics,key=value(\"metrics\"))"`
    ActiveSessions int32  `json:"activeSessions" chronicle:"increment(MbCK2UserLoggedIn,key=value(\"metrics\"));decrement(MbCK2UserLoggedOut,key=value(\"metrics\"))"`
    TotalErrors    int32  `json:"totalErrors" chronicle:"count(MbCK2ErrorOccurred,key=value(\"metrics\"))"`
}

func registerMbCK2SystemMetrics(registry *chronicle.Registry) (readmodels.Model[MbCK2SystemMetrics], error) {
    _, err := chronicle.RegisterEvent[MbCK2OrderPlacedForMetrics](registry, events.WithID("mb-c-k2-order-placed-for-metrics"))
    if err != nil {
        return readmodels.Model[MbCK2SystemMetrics]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCK2UserLoggedIn](registry, events.WithID("mb-c-k2-user-logged-in"))
    if err != nil {
        return readmodels.Model[MbCK2SystemMetrics]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCK2UserLoggedOut](registry, events.WithID("mb-c-k2-user-logged-out"))
    if err != nil {
        return readmodels.Model[MbCK2SystemMetrics]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCK2ErrorOccurred](registry, events.WithID("mb-c-k2-error-occurred"))
    if err != nil {
        return readmodels.Model[MbCK2SystemMetrics]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCK2SystemMetrics](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

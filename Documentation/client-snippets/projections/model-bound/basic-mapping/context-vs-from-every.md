```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCtxVsEveryOrderPlacedForLifecycle struct {
    CustomerName string `json:"customerName"`
}

type MbCtxVsEveryOrderShippedForLifecycle struct {
    TrackingNumber string `json:"trackingNumber"`
}

type MbCtxVsEveryOrderLifecycle struct {
    ID           string     `json:"id" chronicle:"key"`
    PlacedAt     time.Time  `json:"placedAt" chronicle:"context(MbCtxVsEveryOrderPlacedForLifecycle,from=occurred)"`
    ShippedAt    *time.Time `json:"shippedAt" chronicle:"context(MbCtxVsEveryOrderShippedForLifecycle,from=occurred)"`
    LastModified time.Time  `json:"lastModified" chronicle:"every(context=occurred)"`
}

func registerMbCtxVsEveryOrderLifecycle(registry *chronicle.Registry) (readmodels.Model[MbCtxVsEveryOrderLifecycle], error) {
    if _, err := chronicle.RegisterEvent[MbCtxVsEveryOrderPlacedForLifecycle](registry, events.WithID("mb-ctx-vs-every-order-placed-for-lifecycle")); err != nil {
        return readmodels.Model[MbCtxVsEveryOrderLifecycle]{}, err
    }
    if _, err := chronicle.RegisterEvent[MbCtxVsEveryOrderShippedForLifecycle](registry, events.WithID("mb-ctx-vs-every-order-shipped-for-lifecycle")); err != nil {
        return readmodels.Model[MbCtxVsEveryOrderLifecycle]{}, err
    }
    return chronicle.RegisterReadModel[MbCtxVsEveryOrderLifecycle](registry)
}
```

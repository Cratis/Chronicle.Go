```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCnt3OrderPlaced struct{}

type MbCnt3OrderCancelled struct{}

type MbCnt3EventMetrics struct {
    ID              string `json:"id" chronicle:"key"`
    TotalOrders     int32  `json:"totalOrders" chronicle:"count(MbCnt3OrderPlaced)"`
    CancelledOrders int32  `json:"cancelledOrders" chronicle:"count(MbCnt3OrderCancelled)"`
}

func registerMbCnt3EventMetrics(registry *chronicle.Registry) (readmodels.Model[MbCnt3EventMetrics], error) {
    _, err := chronicle.RegisterEvent[MbCnt3OrderPlaced](registry, events.WithID("mb-cnt3-order-placed"))
    if err != nil {
        return readmodels.Model[MbCnt3EventMetrics]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCnt3OrderCancelled](registry, events.WithID("mb-cnt3-order-cancelled"))
    if err != nil {
        return readmodels.Model[MbCnt3EventMetrics]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCnt3EventMetrics](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

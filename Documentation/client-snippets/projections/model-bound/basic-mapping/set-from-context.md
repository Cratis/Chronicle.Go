```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCtxOrderPlacedForAudit struct {
    CustomerName string `json:"customerName"`
}

type MbCtxAuditedOrder struct {
    ID           string    `json:"id" chronicle:"key"`
    CustomerName string    `json:"customerName" chronicle:"set(MbCtxOrderPlacedForAudit,from=customerName)"`
    OrderedAt    time.Time `json:"orderedAt" chronicle:"context(MbCtxOrderPlacedForAudit,from=occurred)"`
}

func registerMbCtxAuditedOrder(registry *chronicle.Registry) (readmodels.Model[MbCtxAuditedOrder], error) {
    if _, err := chronicle.RegisterEvent[MbCtxOrderPlacedForAudit](registry, events.WithID("mb-ctx-order-placed-for-audit")); err != nil {
        return readmodels.Model[MbCtxAuditedOrder]{}, err
    }
    return chronicle.RegisterReadModel[MbCtxAuditedOrder](registry)
}
```

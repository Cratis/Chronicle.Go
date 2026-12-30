```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbFE2AuditableInventoryChanged struct {
    Reason string `json:"reason"`
}

type MbFE2AuditableInventoryStatus struct {
    ID                string    `json:"id" chronicle:"key"`
    LastModified      time.Time `json:"lastModified" chronicle:"every(context=occurred)"`
    LastEventSequence uint64    `json:"lastEventSequence" chronicle:"every(context=sequenceNumber)"`
    LastCorrelationID string    `json:"lastCorrelationId" chronicle:"every(context=correlationId)"`
}

func registerMbFE2AuditableInventoryStatus(registry *chronicle.Registry) (readmodels.Model[MbFE2AuditableInventoryStatus], error) {
    auditableInventoryChanged, err := chronicle.RegisterEvent[MbFE2AuditableInventoryChanged](registry, events.WithID("mb-f-e2-auditable-inventory-changed"))
    if err != nil {
        return readmodels.Model[MbFE2AuditableInventoryStatus]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbFE2AuditableInventoryStatus](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(auditableInventoryChanged)))
}
```

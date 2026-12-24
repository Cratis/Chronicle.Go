```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNRUserAction struct {
    UserID     string `json:"userId"`
    ActionType string `json:"actionType"`
}

type MbNRAuditLogEntry struct {
    ID         string `json:"id" chronicle:"key"`
    UserID     string `json:"userId"`
    ActionType string `json:"actionType"`
}

func registerMbNRAuditLogEntry(registry *chronicle.Registry) (readmodels.Model[MbNRAuditLogEntry], error) {
    userAction, err := chronicle.RegisterEvent[MbNRUserAction](registry, events.WithID("mb-n-r-user-action"))
    if err != nil {
        return readmodels.Model[MbNRAuditLogEntry]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNRAuditLogEntry](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userAction),
        projections.NotRewindable()))
}
```

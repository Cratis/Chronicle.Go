```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbPasUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type MbPasUserSummary struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name"`
    Email string `json:"email"`
}

func registerMbPasUserSummary(registry *chronicle.Registry) (readmodels.Model[MbPasUserSummary], error) {
    userCreated, err := chronicle.RegisterEvent[MbPasUserCreated](registry, events.WithID("mb-pas-user-created"))
    if err != nil {
        return readmodels.Model[MbPasUserSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbPasUserSummary](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userCreated),
        projections.Passive()))
}
```

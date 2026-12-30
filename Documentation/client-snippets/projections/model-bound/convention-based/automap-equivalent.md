```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvEqUserRegistered struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type MbCvEqUser struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name"`
    Email string `json:"email"`
}

func registerMbCvEqUser(registry *chronicle.Registry) (readmodels.Model[MbCvEqUser], error) {
    userRegistered, err := chronicle.RegisterEvent[MbCvEqUserRegistered](registry, events.WithID("mb-cv-eq-user-registered"))
    if err != nil {
        return readmodels.Model[MbCvEqUser]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvEqUser](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userRegistered)))
}
```

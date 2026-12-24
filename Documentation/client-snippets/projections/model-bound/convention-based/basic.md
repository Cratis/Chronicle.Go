```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvBasicUserRegistered struct {
    Name         string    `json:"name"`
    Email        string    `json:"email"`
    RegisteredAt time.Time `json:"registeredAt"`
}

type MbCvBasicUser struct {
    ID           string    `json:"id" chronicle:"key"`
    Name         string    `json:"name"`
    Email        string    `json:"email"`
    RegisteredAt time.Time `json:"registeredAt"`
}

func registerMbCvBasicUser(registry *chronicle.Registry) (readmodels.Model[MbCvBasicUser], error) {
    userRegistered, err := chronicle.RegisterEvent[MbCvBasicUserRegistered](registry, events.WithID("mb-cv-basic-user-registered"))
    if err != nil {
        return readmodels.Model[MbCvBasicUser]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvBasicUser](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userRegistered)))
}
```

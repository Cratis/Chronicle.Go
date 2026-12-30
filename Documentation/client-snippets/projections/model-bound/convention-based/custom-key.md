```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvKeyUserRegisteredWithKey struct {
    UserID string `json:"userId"`
    Name   string `json:"name"`
    Email  string `json:"email"`
}

type MbCvKeyUserById struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name"`
    Email string `json:"email"`
}

func registerMbCvKeyUserById(registry *chronicle.Registry) (readmodels.Model[MbCvKeyUserById], error) {
    userRegisteredWithKey, err := chronicle.RegisterEvent[MbCvKeyUserRegisteredWithKey](registry, events.WithID("mb-cv-key-user-registered-with-key"))
    if err != nil {
        return readmodels.Model[MbCvKeyUserById]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvKeyUserById](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userRegisteredWithKey, projections.UsingKey(projections.Path[MbCvKeyUserRegisteredWithKey, string]("userId")))))
}
```

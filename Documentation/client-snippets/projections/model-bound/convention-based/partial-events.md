```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvPartUserRegistered struct {
    Email string `json:"email"`
}

type MbCvPartUserCompleted struct {
    FirstName string `json:"firstName"`
    LastName  string `json:"lastName"`
    Phone     string `json:"phone"`
}

type MbCvPartUser struct {
    ID        string `json:"id" chronicle:"key"`
    Email     string `json:"email"`
    FirstName string `json:"firstName"`
    LastName  string `json:"lastName"`
    Phone     string `json:"phone"`
}

func registerMbCvPartUser(registry *chronicle.Registry) (readmodels.Model[MbCvPartUser], error) {
    userRegistered, err := chronicle.RegisterEvent[MbCvPartUserRegistered](registry, events.WithID("mb-cv-part-user-registered"))
    if err != nil {
        return readmodels.Model[MbCvPartUser]{}, err
    }
    userCompleted, err := chronicle.RegisterEvent[MbCvPartUserCompleted](registry, events.WithID("mb-cv-part-user-completed"))
    if err != nil {
        return readmodels.Model[MbCvPartUser]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvPartUser](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userRegistered),
        projections.FromEvent(userCompleted)))
}
```

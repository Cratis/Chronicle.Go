```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbFE1UserRegistered struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type MbFE1UserNameChanged struct {
    NewName string `json:"newName"`
}

type MbFE1UserEmailChanged struct {
    NewEmail string `json:"newEmail"`
}

type MbFE1UserProfile struct {
    ID          string    `json:"id" chronicle:"key"`
    Name        string    `json:"name" chronicle:"set(MbFE1UserRegistered,from=name);set(MbFE1UserNameChanged,from=newName)"`
    Email       string    `json:"email" chronicle:"set(MbFE1UserRegistered,from=email);set(MbFE1UserEmailChanged,from=newEmail)"`
    LastUpdated time.Time `json:"lastUpdated" chronicle:"every(context=occurred)"`
}

func registerMbFE1UserProfile(registry *chronicle.Registry) (readmodels.Model[MbFE1UserProfile], error) {
    userRegistered, err := chronicle.RegisterEvent[MbFE1UserRegistered](registry, events.WithID("mb-f-e1-user-registered"))
    if err != nil {
        return readmodels.Model[MbFE1UserProfile]{}, err
    }
    userNameChanged, err := chronicle.RegisterEvent[MbFE1UserNameChanged](registry, events.WithID("mb-f-e1-user-name-changed"))
    if err != nil {
        return readmodels.Model[MbFE1UserProfile]{}, err
    }
    userEmailChanged, err := chronicle.RegisterEvent[MbFE1UserEmailChanged](registry, events.WithID("mb-f-e1-user-email-changed"))
    if err != nil {
        return readmodels.Model[MbFE1UserProfile]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbFE1UserProfile](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userRegistered),
        projections.FromEvent(userNameChanged),
        projections.FromEvent(userEmailChanged)))
}
```

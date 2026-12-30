```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvExpUserRegistered struct {
    Name         string    `json:"name"`
    Email        string    `json:"email"`
    RegisteredAt time.Time `json:"registeredAt"`
}

type MbCvExpUser struct {
    ID           string    `json:"id" chronicle:"key"`
    Name         string    `json:"name" chronicle:"set(MbCvExpUserRegistered,from=name)"`
    Email        string    `json:"email" chronicle:"set(MbCvExpUserRegistered,from=email)"`
    RegisteredAt time.Time `json:"registeredAt" chronicle:"set(MbCvExpUserRegistered,from=registeredAt)"`
}

func registerMbCvExpUser(registry *chronicle.Registry) (readmodels.Model[MbCvExpUser], error) {
    _, err := chronicle.RegisterEvent[MbCvExpUserRegistered](registry, events.WithID("mb-cv-exp-user-registered"))
    if err != nil {
        return readmodels.Model[MbCvExpUser]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvExpUser](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbSetFromUserRegisteredForContact struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type MbSetFromUserContact struct {
    ID    string `json:"id" chronicle:"key"`
    Email string `json:"email" chronicle:"set(MbSetFromUserRegisteredForContact,from=email)"`
    Name  string `json:"name" chronicle:"set(MbSetFromUserRegisteredForContact,from=name)"`
}

func registerMbSetFromUserContact(registry *chronicle.Registry) (readmodels.Model[MbSetFromUserContact], error) {
    if _, err := chronicle.RegisterEvent[MbSetFromUserRegisteredForContact](registry, events.WithID("mb-set-from-user-registered-for-contact")); err != nil {
        return readmodels.Model[MbSetFromUserContact]{}, err
    }
    return chronicle.RegisterReadModel[MbSetFromUserContact](registry)
}
```

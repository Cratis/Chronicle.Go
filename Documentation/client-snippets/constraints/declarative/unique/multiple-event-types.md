```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU5UserRegistered struct {
    Email string `json:"email"`
}

type CnU5UserEmailChanged struct {
    NewEmail string `json:"newEmail"`
}

type CnU5UserRemoved struct{}

func registerCnU5(registry *chronicle.Registry) error {
    userRegistered, err := chronicle.RegisterEvent[CnU5UserRegistered](registry, events.WithID("cn-u5-user-registered"))
    if err != nil {
        return err
    }
    userEmailChanged, err := chronicle.RegisterEvent[CnU5UserEmailChanged](registry, events.WithID("cn-u5-user-email-changed"))
    if err != nil {
        return err
    }
    userRemoved, err := chronicle.RegisterEvent[CnU5UserRemoved](registry, events.WithID("cn-u5-user-removed"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueEmail").
        On(userRegistered.Descriptor(), "email").
        On(userEmailChanged.Descriptor(), "newEmail").
        RemovedWith(userRemoved.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

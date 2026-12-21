```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnUc1UserRegistered struct {
    Email       string `json:"email"`
    DisplayName string `json:"displayName"`
}

type CnUc1UserEmailChanged struct {
    NewEmail string `json:"newEmail"`
}

type CnUc1UserRemoved struct{}

func registerCnUc1(registry *chronicle.Registry) error {
    userRegistered, err := chronicle.RegisterEvent[CnUc1UserRegistered](registry, events.WithID("cn-uc1-user-registered"))
    if err != nil {
        return err
    }
    userEmailChanged, err := chronicle.RegisterEvent[CnUc1UserEmailChanged](registry, events.WithID("cn-uc1-user-email-changed"))
    if err != nil {
        return err
    }
    userRemoved, err := chronicle.RegisterEvent[CnUc1UserRemoved](registry, events.WithID("cn-uc1-user-removed"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueEmail").
        On(userRegistered.Descriptor(), "email").
        On(userEmailChanged.Descriptor(), "newEmail").
        IgnoreCasing().
        RemovedWith(userRemoved.Descriptor()).
        WithMessage("That email address is already in use.").
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU2UserRegistered struct {
    Email string `json:"email"`
}

func registerCnU2(registry *chronicle.Registry) error {
    userRegistered, err := chronicle.RegisterEvent[CnU2UserRegistered](registry, events.WithID("cn-u2-user-registered"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueEmail").
        On(userRegistered.Descriptor(), "email").
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU4UserRegistered struct {
    Email string `json:"email"`
}

func registerCnU4(registry *chronicle.Registry) error {
    userRegistered, err := chronicle.RegisterEvent[CnU4UserRegistered](registry, events.WithID("cn-u4-user-registered"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueEmail").
        On(userRegistered.Descriptor(), "email").
        IgnoreCasing().
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

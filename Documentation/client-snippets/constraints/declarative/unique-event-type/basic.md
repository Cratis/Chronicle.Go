```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnE1ProjectInitialized struct{}

func registerCnE1(registry *chronicle.Registry) error {
    projectInitialized, err := chronicle.RegisterEvent[CnE1ProjectInitialized](registry, events.WithID("cn-e1-project-initialized"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueEventTypes(projectInitialized.Descriptor()).
        WithName("UniqueProjectInitialization").
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

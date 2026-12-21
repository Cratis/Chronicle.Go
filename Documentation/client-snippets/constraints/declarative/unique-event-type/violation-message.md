```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnE7ProjectInitialized struct{}

func registerCnE7(registry *chronicle.Registry) error {
    projectInitialized, err := chronicle.RegisterEvent[CnE7ProjectInitialized](registry, events.WithID("cn-e7-project-initialized"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueEventTypes(projectInitialized.Descriptor()).
        WithName("UniqueProjectInitialization").
        WithMessage("A project can only be initialized once.").
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

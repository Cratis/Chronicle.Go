```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnE2ProjectInitialized struct{}

func registerCnE2(registry *chronicle.Registry) error {
    projectInitialized, err := chronicle.RegisterEvent[CnE2ProjectInitialized](registry, events.WithID("cn-e2-project-initialized"))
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

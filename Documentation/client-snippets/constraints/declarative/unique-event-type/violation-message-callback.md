```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
    "fmt"
)

type CnE8ProjectInitialized struct{}

func registerCnE8(registry *chronicle.Registry) error {
    projectInitialized, err := chronicle.RegisterEvent[CnE8ProjectInitialized](registry, events.WithID("cn-e8-project-initialized"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueEventTypes(projectInitialized.Descriptor()).
        WithName("UniqueProjectInitialization").
        WithMessageProvider(func(violation constraints.Violation) string {
            return fmt.Sprintf("Constraint %q was violated - the project has already been initialized.", violation.ConstraintName)
        }).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

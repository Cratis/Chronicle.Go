```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
    "fmt"
)

type CnU10ProjectCreated struct {
    Name string `json:"name"`
}

func registerCnU10(registry *chronicle.Registry) error {
    projectCreated, err := chronicle.RegisterEvent[CnU10ProjectCreated](registry, events.WithID("cn-u10-project-created"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueProjectName").
        On(projectCreated.Descriptor(), "name").
        WithMessageProvider(func(violation constraints.Violation) string {
            return fmt.Sprintf("A project named %q already exists.", violation.Details["PropertyValue"])
        }).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

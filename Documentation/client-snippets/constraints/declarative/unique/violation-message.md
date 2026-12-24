```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU9ProjectCreated struct {
    Name string `json:"name"`
}

func registerCnU9(registry *chronicle.Registry) error {
    projectCreated, err := chronicle.RegisterEvent[CnU9ProjectCreated](registry, events.WithID("cn-u9-project-created"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueProjectName").
        On(projectCreated.Descriptor(), "name").
        WithMessage("A project with this name already exists.").
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU1ProjectCreated struct {
    Name string `json:"name"`
}

type CnU1ProjectRemoved struct{}

func registerCnU1(registry *chronicle.Registry) error {
    projectCreated, err := chronicle.RegisterEvent[CnU1ProjectCreated](registry, events.WithID("cn-u1-project-created"))
    if err != nil {
        return err
    }
    projectRemoved, err := chronicle.RegisterEvent[CnU1ProjectRemoved](registry, events.WithID("cn-u1-project-removed"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueProjectName").
        On(projectCreated.Descriptor(), "name").
        RemovedWith(projectRemoved.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

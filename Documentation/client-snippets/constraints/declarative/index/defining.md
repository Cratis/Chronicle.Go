```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnIdxProjectCreated struct {
    Name string `json:"name"`
}

type CnIdxProjectRemoved struct{}

func registerCnIdx(registry *chronicle.Registry) error {
    projectCreated, err := chronicle.RegisterEvent[CnIdxProjectCreated](registry, events.WithID("cn-idx-project-created"))
    if err != nil {
        return err
    }
    projectRemoved, err := chronicle.RegisterEvent[CnIdxProjectRemoved](registry, events.WithID("cn-idx-project-removed"))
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

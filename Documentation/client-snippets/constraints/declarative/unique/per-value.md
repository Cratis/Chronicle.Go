```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU6MappingVersionRegistered struct {
    VersionID string `json:"versionId"`
}

type CnU6MappingVersionRemoved struct {
    VersionID string `json:"versionId"`
}

type CnU6MappingVersionsRemoved struct{}

func registerCnU6(registry *chronicle.Registry) error {
    mappingVersionRegistered, err := chronicle.RegisterEvent[CnU6MappingVersionRegistered](registry, events.WithID("cn-u6-mapping-version-registered"))
    if err != nil {
        return err
    }
    mappingVersionRemoved, err := chronicle.RegisterEvent[CnU6MappingVersionRemoved](registry, events.WithID("cn-u6-mapping-version-removed"))
    if err != nil {
        return err
    }
    mappingVersionsRemoved, err := chronicle.RegisterEvent[CnU6MappingVersionsRemoved](registry, events.WithID("cn-u6-mapping-versions-removed"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueMappingVersionId").
        WithMode(constraints.PerValue).
        On(mappingVersionRegistered.Descriptor(), "versionId").
        RemovedWith(mappingVersionRemoved.Descriptor(), mappingVersionsRemoved.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

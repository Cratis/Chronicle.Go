```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnE3PersonAliasedTo struct {
    Target string `json:"target"`
}

type CnE3PersonErased struct{}

func registerCnE3(registry *chronicle.Registry) error {
    personAliasedTo, err := chronicle.RegisterEvent[CnE3PersonAliasedTo](registry, events.WithID("cn-e3-person-aliased-to"))
    if err != nil {
        return err
    }
    personErased, err := chronicle.RegisterEvent[CnE3PersonErased](registry, events.WithID("cn-e3-person-erased"))
    if err != nil {
        return err
    }
    definition, err := // One constraint: at most one event drawn from {PersonAliasedTo, PersonErased} per person.
    // A person merged away can no longer be erased, and neither event can occur twice.
    constraints.UniqueEventTypes(personAliasedTo.Descriptor(), personErased.Descriptor()).
        WithName("PersonTerminal").
        WithMessage("This person already has a terminal outcome.").
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

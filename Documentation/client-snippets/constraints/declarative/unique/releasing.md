```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU7OrderPlaced struct {
    Reference string `json:"reference"`
}

type CnU7OrderCancelled struct{}

func registerCnU7(registry *chronicle.Registry) error {
    orderPlaced, err := chronicle.RegisterEvent[CnU7OrderPlaced](registry, events.WithID("cn-u7-order-placed"))
    if err != nil {
        return err
    }
    orderCancelled, err := chronicle.RegisterEvent[CnU7OrderCancelled](registry, events.WithID("cn-u7-order-cancelled"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueOrderReference").
        On(orderPlaced.Descriptor(), "reference").
        RemovedWith(orderCancelled.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

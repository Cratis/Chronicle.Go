```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnE4ShiftStarted struct {
    Location string `json:"location"`
}

type CnE4ShiftEnded struct{}

func registerCnE4(registry *chronicle.Registry) error {
    shiftStarted, err := chronicle.RegisterEvent[CnE4ShiftStarted](registry, events.WithID("cn-e4-shift-started"))
    if err != nil {
        return err
    }
    shiftEnded, err := chronicle.RegisterEvent[CnE4ShiftEnded](registry, events.WithID("cn-e4-shift-ended"))
    if err != nil {
        return err
    }
    definition, err := // At most one open shift per employee. Ending the shift releases the constraint,
    // so the next shift is allowed.
    constraints.UniqueEventTypes(shiftStarted.Descriptor()).
        WithName("OneOpenShift").
        RemovedWith(shiftEnded.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

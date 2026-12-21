```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ModelingEventsAddress struct {
    Street string `json:"street"`
    City   string `json:"city"`
}

// A fact that happened.
type ModelingEventsAddressChanged struct {
    Address ModelingEventsAddress `json:"address"`
}

// An intent (that is a command) or a state blob (that is a read model): not an event.
type ModelingEventsUpdateAddress struct {
    Address ModelingEventsAddress `json:"address"`
}

func registerModelingEventsAddressChanged(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[ModelingEventsAddressChanged](registry, events.WithID("modeling-events-address-changed"))
    return err
}
```

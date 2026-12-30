```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ModelingEventsAddress struct {
    Street string `json:"street"`
    City   string `json:"city"`
}

// One event trying to be everything: consumers must guess what changed.
type ModelingEventsCustomerUpdated struct {
    Name    *string                `json:"name"`
    Email   *string                `json:"email"`
    Address *ModelingEventsAddress `json:"address"`
    Reason  *string                `json:"reason"`
}

// Single-purpose events: each one says exactly what happened.
type ModelingEventsCustomerRenamed struct {
    Name string `json:"name"`
}

type ModelingEventsCustomerEmailChanged struct {
    Email string `json:"email"`
}

type ModelingEventsCustomerRelocated struct {
    Address ModelingEventsAddress `json:"address"`
}

type ModelingEventsCustomerDeactivated struct {
    Reason string `json:"reason"`
}

func registerModelingEventsCustomer(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[ModelingEventsCustomerRenamed](registry, events.WithID("modeling-events-customer-renamed")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[ModelingEventsCustomerEmailChanged](registry, events.WithID("modeling-events-customer-email-changed")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[ModelingEventsCustomerRelocated](registry, events.WithID("modeling-events-customer-relocated")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[ModelingEventsCustomerDeactivated](registry, events.WithID("modeling-events-customer-deactivated"))
    return err
}
```

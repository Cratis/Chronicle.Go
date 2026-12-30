```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type OrderPlaced struct {
    CustomerEmail string `json:"customerEmail"`
}

type OrderNotificationsReactor struct{}

func (*OrderNotificationsReactor) Placed(event OrderPlaced) {}

// Reactors are discovered from what is registered: register the events and each reactor type with the registry.
func registerReactors(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[OrderPlaced](registry, events.WithID("order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*OrderNotificationsReactor](registry, func() *OrderNotificationsReactor { return &OrderNotificationsReactor{} })
}
```

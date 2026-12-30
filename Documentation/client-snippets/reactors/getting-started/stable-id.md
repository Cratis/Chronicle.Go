```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RgBOrderPlaced struct {
    CustomerEmail string `json:"customerEmail"`
}

type RgBNamedOrderNotificationsReactor struct{}

func (*RgBNamedOrderNotificationsReactor) Placed(event RgBOrderPlaced) {

}

func registerRgBNamedOrderNotificationsReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgBOrderPlaced](registry, events.WithID("rg-b-order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgBNamedOrderNotificationsReactor](registry, func() *RgBNamedOrderNotificationsReactor { return &RgBNamedOrderNotificationsReactor{} },
        reactors.WithID("order-notifications"))
}
```

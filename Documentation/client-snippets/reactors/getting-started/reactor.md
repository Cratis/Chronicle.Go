```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "fmt"
)

type RgAOrderPlaced struct {
    CustomerEmail string  `json:"customerEmail"`
    TotalAmount   float64 `json:"totalAmount"`
}

type RgAOrderNotificationsReactor struct{}

func (*RgAOrderNotificationsReactor) Placed(event RgAOrderPlaced, ec events.Context) {
    // Send the notification with the amount and when the order occurred.
    fmt.Println(event.CustomerEmail, event.TotalAmount, ec.Occurred)
}

func registerRgAOrderNotificationsReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgAOrderPlaced](registry, events.WithID("rg-a-order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgAOrderNotificationsReactor](registry, func() *RgAOrderNotificationsReactor { return &RgAOrderNotificationsReactor{} },
        reactors.WithID("order-notifications"))
}
```

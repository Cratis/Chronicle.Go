```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "fmt"
)

type RgEOrderPlaced struct {
    OrderID string `json:"orderId"`
}

type RgEOrderReactor struct{}

func (*RgEOrderReactor) SendNotification(event RgEOrderPlaced) {
    // This code only executes once, when the event is first processed, and is skipped during replay.
    fmt.Println("Notify about", event.OrderID)
}

func registerRgEOrderReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgEOrderPlaced](registry, events.WithID("rg-e-order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgEOrderReactor](registry, func() *RgEOrderReactor { return &RgEOrderReactor{} },
        reactors.OnceOnly("SendNotification"))
}
```

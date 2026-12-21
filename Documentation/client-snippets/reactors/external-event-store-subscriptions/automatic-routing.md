```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RxAShipmentDispatched struct {
    OrderID        string `json:"orderId"`
    TrackingNumber string `json:"trackingNumber"`
}

func registerRxAReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RxAShipmentDispatched](registry, events.WithID("rx-a-shipment-dispatched"), events.WithSourceStore("fulfillment-service")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "fulfillment-reactor", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RxAShipmentDispatched) error {
            return nil
        }),
    })
}
```

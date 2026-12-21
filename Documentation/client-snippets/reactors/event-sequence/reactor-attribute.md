```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RsCShipmentDispatched struct {
    TrackingNumber string `json:"trackingNumber"`
}

func registerRsCReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RsCShipmentDispatched](registry, events.WithID("rs-c-shipment-dispatched")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "shipment-reactor", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RsCShipmentDispatched) error {
            return nil
        }),
    },         reactors.WithEventSequence("fulfillment-events"))
}
```

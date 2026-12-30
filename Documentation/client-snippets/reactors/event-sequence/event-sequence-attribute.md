```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RsBShipmentDispatched struct {
    TrackingNumber string `json:"trackingNumber"`
}

func registerRsBReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RsBShipmentDispatched](registry, events.WithID("rs-b-shipment-dispatched")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "shipment-reactor", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RsBShipmentDispatched) error {
            return nil
        }),
    },         reactors.WithEventSequence("fulfillment-events"))
}
```

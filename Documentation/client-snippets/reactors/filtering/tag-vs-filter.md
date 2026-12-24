```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RfGShipmentDispatched struct {
    TrackingNumber string `json:"trackingNumber"`
}

func registerRfGReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RfGShipmentDispatched](registry, events.WithID("rf-g-shipment-dispatched")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "labeled-shipment-notifier", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RfGShipmentDispatched) error {
            return nil
        }),
    },         // These labels appear on the reactor definition; they do not affect dispatch.
        reactors.WithTags("notifications", "express"),
        // These filter which events are dispatched to the reactor.
        reactors.WithEventTagFilter("express"),
        reactors.WithEventSourceType("shipment"))
}
```

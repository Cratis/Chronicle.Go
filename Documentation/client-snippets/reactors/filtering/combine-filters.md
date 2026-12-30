```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type RfDShipmentDispatched struct {
    TrackingNumber string `json:"trackingNumber"`
}

func registerRfDReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RfDShipmentDispatched](registry, events.WithID("rf-d-shipment-dispatched")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "express-shipment-notifier", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RfDShipmentDispatched) error {
            return nil
        }),
    },         reactors.WithEventTagFilter("express"),
        reactors.WithEventSourceType("shipment"),
        reactors.WithEventStreamType("logistics"))
}

func dispatch(ctx context.Context, store *chronicle.EventStore, trackingNumber string) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), RfDShipmentDispatched{TrackingNumber: trackingNumber},
        eventsequences.WithTags("express"),
        eventsequences.WithRoute(eventsequences.Route{SourceType: "shipment", StreamType: "logistics"}))
    return err
}
```

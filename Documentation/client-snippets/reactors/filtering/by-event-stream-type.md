```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type RfBPaymentCaptured struct {
    Amount float64 `json:"amount"`
}

func registerRfBReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RfBPaymentCaptured](registry, events.WithID("rf-b-payment-captured")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "payment-received-notifier", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RfBPaymentCaptured) error {
            return nil
        }),
    },         reactors.WithEventStreamType("payments"))
}

func captureRfB(ctx context.Context, store *chronicle.EventStore, amount float64) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), RfBPaymentCaptured{Amount: amount},
        eventsequences.WithRoute(eventsequences.Route{StreamType: "payments"}))
    return err
}
```

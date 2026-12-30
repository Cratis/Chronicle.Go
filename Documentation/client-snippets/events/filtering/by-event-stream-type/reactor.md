```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type EfSsPaymentCaptured struct {
    Amount float64 `json:"amount"`
}

func captureEfSs(ctx context.Context, store *chronicle.EventStore, amount float64) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), EfSsPaymentCaptured{Amount: amount},
        eventsequences.WithRoute(eventsequences.Route{StreamType: "payments"}))
    return err
}

func registerEfSsReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EfSsPaymentCaptured](registry, events.WithID("ef-ss-payment-captured")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandler(registry, "payment-notifications",
        func(ctx context.Context, event EfSsPaymentCaptured) error {
            return nil
        },
        reactors.WithEventStreamType("payments"))
}
```

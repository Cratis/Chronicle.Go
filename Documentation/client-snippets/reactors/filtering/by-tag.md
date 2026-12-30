```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type RfCOrderPlaced struct {
    TotalAmount float64 `json:"totalAmount"`
}

func registerRfCReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RfCOrderPlaced](registry, events.WithID("rf-c-order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "priority-order-notifier", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RfCOrderPlaced) error {
            return nil
        }),
    },         reactors.WithEventTagFilter("priority"))
}

func placePriorityOrder(ctx context.Context, store *chronicle.EventStore, totalAmount float64) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), RfCOrderPlaced{TotalAmount: totalAmount},
        eventsequences.WithTags("priority"))
    return err
}
```

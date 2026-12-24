```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RfFOrderPlaced struct {
    TotalAmount float64 `json:"totalAmount"`
}

func registerRfFReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RfFOrderPlaced](registry, events.WithID("rf-f-order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "fast-track-order-notifier", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RfFOrderPlaced) error {
            return nil
        }),
    },         // The reactor receives events that carry either tag.
        reactors.WithEventTagFilter("priority", "express"))
}
```

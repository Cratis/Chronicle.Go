```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RsAOrderPlaced struct {
    OrderID string `json:"orderId"`
}

func registerRsAReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RsAOrderPlaced](registry, events.WithID("rs-a-order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "local-audit", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RsAOrderPlaced) error {
            return nil
        }),
    },         reactors.WithEventLog())
}
```

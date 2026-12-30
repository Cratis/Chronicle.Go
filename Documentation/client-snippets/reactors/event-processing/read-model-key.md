```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reactors"
)

type ReactorOrderLineOrderPlaced struct {
    CustomerID string `json:"customerId"`
}

type ReactorOrderLineAdded struct {
    OrderID string `json:"orderId"`
}

type ReactorOrder struct {
    ID         string `json:"id" chronicle:"key"`
    CustomerID string `json:"customerId"`
}

func registerOrderLineProcessing(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[ReactorOrderLineAdded](registry, events.WithID("reactor-order-line-added")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandler(registry, "order-line-processing",
        func(ctx context.Context, event ReactorOrderLineAdded) error { return nil },
        // The order read model is keyed by the order's event source id, but this event is appended
        // by the line's own event source: resolve the read model key from the event itself.
        reactors.WithReadModelKey(func(_ context.Context, event any, _ events.Context) (readmodels.Key, error) {
            return readmodels.Key(event.(*ReactorOrderLineAdded).OrderID), nil
        }))
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "fmt"
)

type TrOneOrderPlaced struct {
    CustomerID string `json:"customerId"`
    OrderID    string `json:"orderId"`
}

func registerTrOneReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TrOneOrderPlaced](registry, events.WithID("tr-one-order-placed")); err != nil {
        return err
    }
    // Tags only label the reactor; they never filter which events it receives.
    return chronicle.RegisterReactorHandler(registry, "order-confirmation",
        func(ctx context.Context, event TrOneOrderPlaced) error {
            fmt.Println("Order confirmation for", event.OrderID)
            return nil
        },
        reactors.WithTags("Notifications"))
}
```

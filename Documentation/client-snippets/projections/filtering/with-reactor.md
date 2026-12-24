```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
    "fmt"
)

type FlROrderPlaced struct {
    CustomerID  string  `json:"customerId"`
    TotalAmount float64 `json:"totalAmount"`
}

type FlROrderSummary struct {
    ID          string  `json:"id" chronicle:"key"`
    TotalAmount float64 `json:"totalAmount"`
}

// Projection: receives every OrderPlaced.
func orderSummary(model readmodels.Model[FlROrderSummary], placed events.Type[FlROrderPlaced]) (projections.Declaration, error) {
    builder := projections.NewBuilder("filtering-order-summary", model)
    projections.From(builder, placed, nil, projections.UsingKey(projections.Path[FlROrderPlaced, string]("customerId")))
    return builder.Build()
}

// Reactor: receives only OrderPlaced events appended with the "premium" tag.
func registerPremiumOrderNotifier(registry *chronicle.Registry) error {
    return chronicle.RegisterReactorHandler(registry, "premium-order-notifier",
        func(ctx context.Context, event FlROrderPlaced) error {
            fmt.Println("Premium order from", event.CustomerID)
            return nil
        },
        reactors.WithEventTagFilter("premium"))
}

// The append carries the tag for orders that qualify.
func appendPremiumOrder(ctx context.Context, store *chronicle.EventStore, orderID events.SourceID, customerID string, total float64) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, orderID, FlROrderPlaced{CustomerID: customerID, TotalAmount: total},
        eventsequences.WithTags("premium"))
    return err
}
```

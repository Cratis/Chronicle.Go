```go
import (
    "errors"
    "github.com/cratis/chronicle.go/transactions"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/eventsequences"
    "errors"
)

type TransactionalOrderPlaced struct {
    OrderID string  `json:"orderId"`
    Total   float64 `json:"total"`
}

type TransactionalInventoryReserved struct {
    Item     string `json:"item"`
    Quantity int32  `json:"quantity"`
}

func commitOrder(ctx context.Context, store *chronicle.EventStore) (err error) {
    unit, owner, err := transactions.Begin(ctx, store.EventLog())
    if err != nil {
        return err
    }
    defer func() { err = errors.Join(err, owner.Rollback()) }()

    if err = unit.Stage(ctx, []eventsequences.Entry{
        {Source: "order-123", Event: TransactionalOrderPlaced{OrderID: "order-123", Total: 99.95}},
        {Source: "inventory-widget", Event: TransactionalInventoryReserved{Item: "widget", Quantity: 1}},
    }); err != nil {
        return err
    }

    result, err := owner.Commit(ctx)
    if err != nil {
        return err // An unknown outcome means reconciliation, never an automatic retry.
    }
    // Commit reports a rejected batch through the result; it does not throw.
    return result.Err()
}
```

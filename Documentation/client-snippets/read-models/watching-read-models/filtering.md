```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type WatchfOrder struct {
    ID          string  `json:"id" chronicle:"key"`
    TotalAmount float64 `json:"totalAmount"`
}

func watchLargeOrders(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[WatchfOrder], threshold float64) error {
    subscription, err := readmodels.For(store.ReadModels(), model).Watch(ctx)
    if err != nil {
        return err
    }
    defer subscription.Close()
    for change, err := range subscription.Values() {
        if err != nil {
            return err
        }
        if change.HasValue && change.Value.TotalAmount > threshold {
            fmt.Printf("%s: %.2f\n", change.Key, change.Value.TotalAmount)
        }
    }
    return nil
}
```

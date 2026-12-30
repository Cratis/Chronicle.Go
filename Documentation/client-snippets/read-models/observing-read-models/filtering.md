```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type OrObfOrder struct {
    ID     string `json:"id" chronicle:"key"`
    Status string `json:"status"`
}

func subscribeToConfirmedOrders(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[OrObfOrder]) error {
    subscription, err := readmodels.For(store.ReadModels(), model).Watch(ctx)
    if err != nil {
        return err
    }
    defer subscription.Close()
    for change, err := range subscription.Values() {
        if err != nil {
            return err
        }
        // Filtering happens client-side, on each change.
        if change.HasValue && change.Value.Status == "confirmed" {
            fmt.Println("Confirmed:", change.Key)
        }
    }
    return nil
}
```

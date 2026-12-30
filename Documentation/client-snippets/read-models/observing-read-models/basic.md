```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type OrObOrder struct {
    ID     string `json:"id" chronicle:"key"`
    Status string `json:"status"`
}

// The caller cancels ctx when the list is no longer needed.
func subscribeToOrders(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[OrObOrder]) error {
    subscription, err := readmodels.For(store.ReadModels(), model).Watch(ctx)
    if err != nil {
        return err
    }
    defer subscription.Close()
    for change, err := range subscription.Values() {
        if err != nil {
            return err
        }
        fmt.Println("Changed:", change.Key)
    }
    return nil
}
```

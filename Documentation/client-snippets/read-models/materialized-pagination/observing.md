```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type MpoProduct struct {
    ID    string  `json:"id" chronicle:"key"`
    Name  string  `json:"name"`
    Price float64 `json:"price"`
}

func observeProducts(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[MpoProduct]) error {
    subscription, err := readmodels.For(store.ReadModels(), model).Materialized().ObserveInstances(ctx, &readmodels.Window{Take: 50})
    if err != nil {
        return err
    }
    // Close when done to release the change stream.
    defer subscription.Close()
    for products, err := range subscription.Values() {
        if err != nil {
            return err
        }
        // Called whenever the stored instances change.
        fmt.Printf("Products updated: %d in view\n", len(products))
    }
    return nil
}
```

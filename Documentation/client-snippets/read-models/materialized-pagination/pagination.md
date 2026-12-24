```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type MppOrder struct {
    ID           string  `json:"id" chronicle:"key"`
    CustomerName string  `json:"customerName"`
    Total        float64 `json:"total"`
}

func getPages(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[MppOrder]) error {
    orders := readmodels.For(store.ReadModels(), model).Materialized()
    for page := int32(0); page < 3; page++ {
        // Pages of 20: skip what earlier pages returned.
        window, err := orders.GetInstances(ctx, &readmodels.Window{Skip: page * 20, Take: 20})
        if err != nil {
            return err
        }
        fmt.Printf("Page %d: %d orders\n", page+1, len(window))
    }
    return nil
}
```

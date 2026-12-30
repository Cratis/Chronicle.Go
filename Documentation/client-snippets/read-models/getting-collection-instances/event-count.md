```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type GetIOrder struct {
    ID    string  `json:"id" chronicle:"key"`
    Total float64 `json:"total"`
}

func replayOrders(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[GetIOrder]) error {
    eventCount := events.Count(1000)
    orders, err := readmodels.For(store.ReadModels(), model).GetAll(ctx, &eventCount)
    if err != nil {
        return err
    }
    fmt.Printf("Replayed %d orders from the capped history.\n", len(orders.Instances))
    return nil
}
```

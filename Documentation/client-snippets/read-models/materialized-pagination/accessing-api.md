```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type MpOrder struct {
    ID           string  `json:"id" chronicle:"key"`
    CustomerName string  `json:"customerName"`
    Total        float64 `json:"total"`
}

func getOrders(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[MpOrder]) ([]MpOrder, error) {
    // Reach through the reader to the materialized API.
    return readmodels.For(store.ReadModels(), model).Materialized().GetInstances(ctx, nil)
}
```

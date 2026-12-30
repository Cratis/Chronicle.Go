```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type MpnOrder struct {
    ID           string  `json:"id" chronicle:"key"`
    CustomerName string  `json:"customerName"`
    Total        float64 `json:"total"`
}

func getOrders(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[MpnOrder]) ([]MpnOrder, error) {
    // The first window, spelled out: skip nothing, take the default page of 50.
    return readmodels.For(store.ReadModels(), model).Materialized().GetInstances(ctx, &readmodels.Window{Skip: 0, Take: 50})
}
```

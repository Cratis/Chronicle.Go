```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type GsRetrieveOrderSummary struct {
    ID          string  `json:"id" chronicle:"key"`
    TotalAmount float64 `json:"totalAmount"`
}

func getOrderSummary(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[GsRetrieveOrderSummary], orderID string) (readmodels.Instance[GsRetrieveOrderSummary], error) {
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(orderID))
}
```

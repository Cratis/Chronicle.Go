```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type PrGMonthlyRevenueReport struct {
    ID           string  `json:"id" chronicle:"key"`
    TotalRevenue float64 `json:"totalRevenue"`
}

func generateReport(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[PrGMonthlyRevenueReport], reportID string) (readmodels.Instance[PrGMonthlyRevenueReport], error) {
    // This folds the events on demand: nothing is read from a materialized sink.
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(reportID))
}
```

```go
import (
    "encoding/json"
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

type PdlOrderSummary struct {
    OrderID string `json:"orderId"`
}

func orderSummaries(ctx context.Context, store *chronicle.EventStore) ([]PdlOrderSummary, error) {
    result, err := store.QueryProjection(ctx, `projection OrderSummary
  from OrderPlaced`)
    if err != nil {
        return nil, err
    }
    summaries := make([]PdlOrderSummary, 0, len(result.ReadModelEntries))
    for _, entry := range result.ReadModelEntries {
        var summary PdlOrderSummary
        if err := json.Unmarshal([]byte(entry), &summary); err != nil {
            return nil, err
        }
        summaries = append(summaries, summary)
    }
    return summaries, nil
}
```

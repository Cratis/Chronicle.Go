```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type GetSaOrder struct {
    ID    string  `json:"id" chronicle:"key"`
    Total float64 `json:"total"`
}

func analyzeSnapshots(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[GetSaOrder], orderID readmodels.Key) error {
    snapshots, err := readmodels.For(store.ReadModels(), model).GetSnapshots(ctx, orderID)
    if err != nil {
        return err
    }
    for _, snapshot := range snapshots {
        fmt.Printf("Snapshot at %s:\n", snapshot.Occurred)
        fmt.Printf("  Correlation ID: %s\n", snapshot.CorrelationID)
        fmt.Printf("  Event count: %d\n", len(snapshot.Events))
        fmt.Printf("  State: %+v\n", snapshot.Instance)
    }
    return nil
}
```

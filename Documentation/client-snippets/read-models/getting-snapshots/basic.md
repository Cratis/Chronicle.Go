```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type GetSnOrder struct {
    ID    string  `json:"id" chronicle:"key"`
    Total float64 `json:"total"`
}

func countSnapshots(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[GetSnOrder], orderID readmodels.Key) error {
    snapshots, err := readmodels.For(store.ReadModels(), model).GetSnapshots(ctx, orderID)
    if err != nil {
        return err
    }
    fmt.Printf("Found %d snapshots.\n", len(snapshots))
    return nil
}
```

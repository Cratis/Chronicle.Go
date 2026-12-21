```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/observation"
    "fmt"
)

func removeObserver(ctx context.Context, store *chronicle.EventStore) error {
    result, err := store.Observers().Remove(ctx, "the-observer")
    if err != nil {
        return err
    }
    if result.Outcome != observation.Removed {
        fmt.Printf("Not removed: %v in namespace %s\n", result.Outcome, result.BlockingNamespace)
    }
    return nil
}
```

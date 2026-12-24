```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/observation"
    "fmt"
)

func retryFirstFailedPartition(ctx context.Context, store *chronicle.EventStore, reactorID observation.ID) error {
    failed, err := store.Observers().FailedPartitions(ctx, reactorID)
    if err != nil || len(failed) == 0 {
        return err
    }
    outcome, err := store.Observers().RetryPartition(ctx, reactorID, events.EventLog, failed[0].Partition())
    if err != nil {
        return err
    }
    // Handle the outcome before reporting recovery as successful.
    fmt.Println("Retry outcome:", outcome)
    return nil
}
```

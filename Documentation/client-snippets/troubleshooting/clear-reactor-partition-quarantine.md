```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/observation"
    "fmt"
)

func clearQuarantine(ctx context.Context, store *chronicle.EventStore, reactorID observation.ID) error {
    failed, err := store.Observers().FailedPartitions(ctx, reactorID)
    if err != nil {
        return err
    }
    for _, partition := range failed {
        if !partition.IsQuarantined() {
            continue
        }
        result, err := store.Observers().ClearPartitionQuarantine(ctx, reactorID, events.EventLog, partition.Partition(), true)
        if err != nil {
            return err
        }
        // Handle the result before reporting recovery as successful.
        fmt.Println("Quarantine cleared:", result)
        break
    }
    return nil
}
```

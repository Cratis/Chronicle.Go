```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/eventsequences"
    "fmt"
)

func readMetadata(ctx context.Context, store *chronicle.EventStore) error {
    // Call only after your application authorizes access to these events.
    history, err := store.EventLog().ReadFrom(ctx, 42, eventsequences.FromFilter{})
    if err != nil || len(history) == 0 {
        return err
    }
    context := history[0].Context
    fmt.Printf("%s: %s\n", context.StreamType, context.CausedBy.Name)
    return nil
}
```

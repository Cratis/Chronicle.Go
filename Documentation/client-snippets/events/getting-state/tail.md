```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

func captureTail(ctx context.Context, store *chronicle.EventStore) (events.SequenceNumber, bool, error) {
    // Persists the current tail so processing can resume later.
    return store.EventLog().Tail(ctx, eventsequences.TailFilter{})
}
```

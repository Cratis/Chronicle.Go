```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

func readLast(ctx context.Context, store *chronicle.EventStore, count int) ([]events.Appended, error) {
    // Reads from the computed start and trims in memory to the requested count.
    tail, exists, err := store.EventLog().Tail(ctx, eventsequences.TailFilter{})
    if err != nil || !exists {
        return nil, err
    }
    start := events.SequenceNumber(0)
    if uint64(tail) >= uint64(count) {
        start = tail - events.SequenceNumber(count-1)
    }
    history, err := store.EventLog().ReadFrom(ctx, start, eventsequences.FromFilter{})
    if err != nil {
        return nil, err
    }
    return history[max(0, len(history)-count):], nil
}
```

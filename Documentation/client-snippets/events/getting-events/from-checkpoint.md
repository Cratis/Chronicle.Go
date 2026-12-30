```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

func readFrom(ctx context.Context, store *chronicle.EventStore, sequenceNumber events.SequenceNumber) ([]events.Appended, error) {
    // Replays from a known checkpoint to rebuild projections or read models.
    return store.EventLog().ReadFrom(ctx, sequenceNumber, eventsequences.FromFilter{})
}
```

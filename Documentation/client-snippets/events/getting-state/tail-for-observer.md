```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

func relevantTail(ctx context.Context, store *chronicle.EventStore, observed []events.TypeRef) (events.SequenceNumber, bool, error) {
    // Uses the observer's event type filters to compute the relevant tail.
    return store.EventLog().TailForObserver(ctx, observed)
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

func redactWithoutReason(ctx context.Context, store *chronicle.EventStore, sequenceNumber events.SequenceNumber) error {
    // A reason is required: use a neutral one that does not itself contain personal data.
    return store.EventLog().Redact(ctx, sequenceNumber, "Unknown")
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

func redact(ctx context.Context, store *chronicle.EventStore, sequenceNumber events.SequenceNumber) error {
    return store.EventLog().Redact(ctx, sequenceNumber, "GDPR erasure request")
}
```

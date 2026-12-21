```go
import (
    "github.com/cratis/chronicle.go/identities"
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/metadata"
)

// An illustrative subset of the fields of events.Context.
type eventContextShape struct {
    SequenceNumber events.SequenceNumber
    SourceID       events.SourceID
    Occurred       time.Time
    CorrelationID  metadata.CorrelationID
    CausedBy       identities.Identity
}
```

```go
import (
    "github.com/cratis/chronicle.go/events"
)

func inboxSequence() events.SequenceID {
    // Resolves to: "inbox-source-event-store"
    return events.SequenceID(events.InboxPrefix + "source-event-store")
}
```

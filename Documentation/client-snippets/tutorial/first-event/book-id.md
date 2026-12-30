```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/google/uuid"
)

// A book's event source id is the string form of a UUID.
func newBookID() events.SourceID {
    return events.SourceID(uuid.NewString())
}
```

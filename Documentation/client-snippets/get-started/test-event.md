```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

// An event is an immutable fact.
type TestEvent struct {
    Message string `json:"message"`
}

func registerTestEvent(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[TestEvent](registry, events.WithID("test-event"))
    return err
}
```

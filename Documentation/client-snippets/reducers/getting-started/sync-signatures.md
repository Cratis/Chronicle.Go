```go
import (
    "github.com/cratis/chronicle.go/events"
)

// A fold takes the event, the current state and, optionally, the event context.
// Without context:
func withoutContext(event OrderChanged, current *OrderState) (*OrderState, error) { return current, nil }

// With context:
func withContext(event OrderChanged, current *OrderState, ec events.Context) (*OrderState, error) {
    return current, nil
}

type OrderChanged struct{}

type OrderState struct {
    ID string `json:"id" chronicle:"key"`
}
```

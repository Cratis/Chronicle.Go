```go
import (
    "github.com/cratis/chronicle.go/events"
)

type OrderEvent struct{}

type OrderState struct {
    ID string `json:"id" chronicle:"key"`
}

// The event context gives access to the occurred time, the correlation id and more.
func process(event OrderEvent, current *OrderState, ec events.Context) *OrderState {
    return current
}
```

```go
import (
    "time"
)

type OrderEvent struct{}

type OrderState struct {
    ID        string    `json:"id" chronicle:"key"`
    UpdatedAt time.Time `json:"updatedAt"`
}

// Process the event and return the new state.
func process(event OrderEvent, current *OrderState) *OrderState {
    return current
}
```

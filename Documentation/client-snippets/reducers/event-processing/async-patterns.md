```go
import (
    "context"
    "github.com/cratis/chronicle.go/events"
)

type OrderEvent struct{}

type OrderState struct {
    ID string `json:"id" chronicle:"key"`
}

// Go has no async/await; a fold that does I/O takes a context.Context and may return an error.
// Without event context:
func processWithError(ctx context.Context, event OrderEvent, current *OrderState) (*OrderState, error) {
    return current, ctx.Err()
}

// With event context:
func processWithContext(ctx context.Context, event OrderEvent, current *OrderState, ec events.Context) (*OrderState, error) {
    return current, ctx.Err()
}
```

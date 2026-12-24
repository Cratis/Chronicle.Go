```go
import (
    "context"
    "github.com/cratis/chronicle.go/events"
)

// Go has no async/await: a fold is an ordinary function that may take a context.Context first
// and block on I/O itself. Without event context:
func withoutContext(ctx context.Context, event OrderChanged, current *OrderState) (*OrderState, error) {
    return current, ctx.Err()
}

// With event context:
func withContext(ctx context.Context, event OrderChanged, current *OrderState, ec events.Context) (*OrderState, error) {
    return current, ctx.Err()
}

type OrderChanged struct{}

type OrderState struct {
    ID string `json:"id" chronicle:"key"`
}
```

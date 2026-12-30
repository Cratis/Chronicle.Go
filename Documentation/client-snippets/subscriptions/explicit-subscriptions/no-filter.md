```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

func subscribeToEverything(ctx context.Context, store *chronicle.EventStore) error {
    // All events from the fulfillment-service outbox are forwarded.
    return store.Subscriptions().Subscribe(ctx, "all-fulfillment-events", "fulfillment-service")
}
```

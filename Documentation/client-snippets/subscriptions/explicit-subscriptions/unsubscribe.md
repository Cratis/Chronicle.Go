```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

func unsubscribe(ctx context.Context, store *chronicle.EventStore) error {
    return store.Subscriptions().Unsubscribe(ctx, "orders-from-fulfillment")
}
```

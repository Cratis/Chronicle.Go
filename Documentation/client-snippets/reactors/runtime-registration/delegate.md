```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

// Go reactors are registered before the client starts; at runtime you can stop one.
func unregisterOrdersBridge(ctx context.Context, store *chronicle.EventStore) error {
    return store.UnregisterReactor(ctx, "orders-bridge")
}
```

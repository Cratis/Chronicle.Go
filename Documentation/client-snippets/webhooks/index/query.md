```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/webhooks"
)

func getAllWebhooks(ctx context.Context, store *chronicle.EventStore) ([]webhooks.Definition, error) {
    return store.Webhooks().GetAll(ctx)
}
```

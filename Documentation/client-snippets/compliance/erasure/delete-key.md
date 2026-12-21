```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

func deleteKey(ctx context.Context, store *chronicle.EventStore) error {
    return store.Compliance().DeleteEncryptionKeyFor(ctx, "person-42")
}
```

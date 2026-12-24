```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

func allowNewKey(ctx context.Context, store *chronicle.EventStore) error {
    return store.Compliance().AllowNewEncryptionKeyFor(ctx, "person-42")
}
```

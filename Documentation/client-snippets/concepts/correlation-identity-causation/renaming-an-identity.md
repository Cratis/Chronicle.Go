```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

func renameIdentity(ctx context.Context, store *chronicle.EventStore) error {
    _, err := store.Identities().Rename(ctx, "subject-42", "Jane Austen")
    return err
}
```

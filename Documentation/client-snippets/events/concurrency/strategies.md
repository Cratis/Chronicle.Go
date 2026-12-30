```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type ConcurrencyAccountNameChanged struct {
    NewName string `json:"newName"`
}

func updateAccount(ctx context.Context, store *chronicle.EventStore, accountID events.SourceID, newName string) error {
    // The default optimistic strategy resolves the scope from the current tail.
    scope, err := store.EventLog().ResolveScope(ctx, eventsequences.ScopeFilter{SourceID: &accountID})
    if err != nil {
        return err
    }
    _, err = store.EventLog().AppendWithMetadata(ctx, accountID, ConcurrencyAccountNameChanged{NewName: newName}, eventsequences.WithScope(scope))
    return err
}
```

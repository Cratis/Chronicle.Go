```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvCc1AccountOpened struct {
    AccountName string `json:"accountName"`
}

func openAccount(ctx context.Context, store *chronicle.EventStore, accountID events.SourceID, accountName string) error {
    scope := eventsequences.Scope{
        Expectation: eventsequences.Exact(42),
        Filter:      eventsequences.ScopeFilter{SourceID: &accountID},
    }
    _, err := store.EventLog().AppendWithMetadata(ctx, accountID, EvCc1AccountOpened{AccountName: accountName}, eventsequences.WithScope(scope))
    return err
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvCc8PartitionOpened struct {
    Name string `json:"name"`
}

// Application-wide: every first append into a scope the optimistic strategy resolves is checked.
func firstAppendCheckOptions() []chronicle.ClientOption {
    return []chronicle.ClientOption{chronicle.WithCheckFirstAppendIntoAScope(true)}
}

// Per append: ask for the same check on one behavior, without turning it on everywhere.
func tryOpenPartition(ctx context.Context, store *chronicle.EventStore, accountID events.SourceID, name string) (bool, error) {
    scope, err := store.EventLog().ResolveScope(ctx, eventsequences.ScopeFilter{SourceID: &accountID})
    if err != nil {
        return false, err
    }
    result, err := store.EventLog().Append(ctx, accountID, EvCc8PartitionOpened{Name: name}, eventsequences.WithScope(scope))
    if err != nil {
        return false, err
    }
    return len(result.ConcurrencyViolations) == 0, result.Err()
}
```

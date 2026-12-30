```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvCc2AccountOpened struct {
    AccountName string `json:"accountName"`
}

func tryOpenAccount(ctx context.Context, store *chronicle.EventStore, accountID events.SourceID, accountName string) (bool, error) {
    scope := eventsequences.Scope{
        // Expect no event for this account yet.
        Expectation: eventsequences.NoMatchingEvent(),
        Filter:      eventsequences.ScopeFilter{SourceID: &accountID},
    }
    result, err := store.EventLog().Append(ctx, accountID, EvCc2AccountOpened{AccountName: accountName}, eventsequences.WithScope(scope))
    if err != nil {
        return false, err
    }
    if len(result.ConcurrencyViolations) > 0 {
        // Another writer appended for this account first: reload state and decide whether to retry.
        return false, nil
    }
    return true, result.Err()
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvCc5AccountSettingsUpdated struct {
    Settings string `json:"settings"`
}

func updateAccountSettings(ctx context.Context, store *chronicle.EventStore, accountID events.SourceID, settings string) error {
    sourceType := events.SourceType("BankAccount")
    streamType := events.StreamType("AccountManagement")
    scope := eventsequences.Scope{
        Expectation: eventsequences.Exact(10),
        Filter:      eventsequences.ScopeFilter{SourceID: &accountID, SourceType: &sourceType, StreamType: &streamType},
    }
    _, err := store.EventLog().AppendWithMetadata(ctx, accountID, EvCc5AccountSettingsUpdated{Settings: settings},
        eventsequences.WithScope(scope),
        eventsequences.WithRoute(eventsequences.Route{SourceType: sourceType, StreamType: streamType}))
    return err
}
```

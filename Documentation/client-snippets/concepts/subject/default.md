```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubjectAuthorRegistered struct {
    Name string `json:"name"`
}

func registerAuthor(ctx context.Context, store *chronicle.EventStore, authorID events.SourceID, name string) error {
    // The subject defaults to the event source id; encryption keys for any PII on SubjectAuthorRegistered
    // are keyed by authorID.
    _, err := store.EventLog().Append(ctx, authorID, SubjectAuthorRegistered{Name: name})
    return err
}
```

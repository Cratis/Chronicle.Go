```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ChildAppendUserAdded struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

// The event source id is the group, so the child's parent is the group by default.
func addUserToGroup(ctx context.Context, store *chronicle.EventStore, groupID events.SourceID, userID, role string) error {
    result, err := store.EventLog().Append(ctx, groupID, ChildAppendUserAdded{UserID: userID, Role: role})
    if err != nil {
        return err
    }
    return result.Err()
}
```

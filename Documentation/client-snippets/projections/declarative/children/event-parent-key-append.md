```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ChildAppendGroupUserAdded struct {
    GroupID string `json:"groupId"`
    UserID  string `json:"userId"`
    Role    string `json:"role"`
}

// The event source id is the user; the group id travels in the event for the parent key.
func addUserToGroup(ctx context.Context, store *chronicle.EventStore, userID events.SourceID, groupID, role string) error {
    result, err := store.EventLog().Append(ctx, userID, ChildAppendGroupUserAdded{GroupID: groupID, UserID: string(userID), Role: role})
    if err != nil {
        return err
    }
    return result.Err()
}
```

```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/observation"
    "errors"
)

type UserRegistered struct {
    Name string `json:"name"`
}

type UserRenamed struct {
    Name string `json:"name"`
}

type UserRemoved struct{}

type IndexOperation struct {
    User   events.SourceID
    Name   string
    Delete bool
}

type SearchIndex interface {
    Bulk(ctx context.Context, operations []IndexOperation) (rejected []events.SourceID, throttled []events.SourceID, err error)
}

// Users indexes users with one bulk request per page.
type Users struct{ index SearchIndex }

func (u *Users) Index(ctx context.Context, batch *observation.EventBatch, bc observation.BatchContext) error {
    var operations []IndexOperation
    for _, item := range batch.All() {
        switch event := item.Event.(type) {
        case UserRegistered:
            operations = append(operations, IndexOperation{User: item.Context.SourceID, Name: event.Name})
        case UserRenamed:
            operations = append(operations, IndexOperation{User: item.Context.SourceID, Name: event.Name})
        case UserRemoved:
            operations = append(operations, IndexOperation{User: item.Context.SourceID, Delete: true})
        }
    }
    rejected, throttled, err := u.index.Bulk(ctx, operations)
    if err != nil {
        return err // Every partition in the batch fails at its first event.
    }
    for _, user := range rejected {
        if err := batch.Fail(user, errors.New("rejected by the index")); err != nil {
            return err
        }
    }
    for _, user := range throttled {
        if err := batch.Defer(user, 30*time.Second); err != nil {
            return err
        }
    }
    return nil
}

func registerUsers(registry *chronicle.Registry, index SearchIndex) error {
    return chronicle.RegisterReactor[*Users](registry, func() *Users { return &Users{index} },
        reactors.WithID("users-index"),
        reactors.WithBatchMethod("Index",
            observation.Observes[UserRegistered](),
            observation.Observes[UserRenamed](),
            observation.Observes[UserRemoved]()))
}
```

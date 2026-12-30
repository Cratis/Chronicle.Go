```go
import (
    "context"
    "time"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type BookBorrowed struct {
    Member  string    `json:"member"`
    DueDate time.Time `json:"dueDate"`
}

type LendingService struct {
    eventLog *eventsequences.Sequence
}

func registerBookBorrowed(registry *chronicle.Registry) (events.Type[BookBorrowed], error) {
    return chronicle.RegisterEvent[BookBorrowed](registry, events.WithID("book-borrowed"))
}

func (s LendingService) Lend(ctx context.Context, bookID events.SourceID, member string, dueDate time.Time) error {
    result, err := s.eventLog.Append(ctx, bookID, BookBorrowed{Member: member, DueDate: dueDate})
    if err != nil {
        return err
    }
    return result.Err()
}
```

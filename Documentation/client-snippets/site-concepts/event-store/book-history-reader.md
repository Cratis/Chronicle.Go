```go
import (
    "context"

    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type BookHistoryReader struct {
    eventLog *eventsequences.Sequence
    borrowed events.Type[BookBorrowed]
}

func (r BookHistoryReader) GetBorrowings(ctx context.Context, bookID events.SourceID) ([]events.Appended, error) {
    return r.eventLog.ReadSource(ctx, bookID, eventsequences.SourceFilter{
        EventTypes: []events.TypeRef{r.borrowed.Ref()},
    })
}
```

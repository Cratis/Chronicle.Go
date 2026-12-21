```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/google/uuid"
)

type GetStartedAppendBookAdded struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

func addBook(ctx context.Context, store *chronicle.EventStore) (events.SourceID, error) {
    bookID := events.SourceID(uuid.NewString())
    result, err := store.EventLog().Append(ctx, bookID, GetStartedAppendBookAdded{Title: "The Pragmatic Programmer", Isbn: "978-0135957059"})
    if err != nil {
        return "", err
    }
    return bookID, result.Err()
}
```

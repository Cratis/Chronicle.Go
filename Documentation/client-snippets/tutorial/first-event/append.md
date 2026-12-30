```go
import (
    "context"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

func addBook(ctx context.Context, store *chronicle.EventStore) (events.SourceID, error) {
    book := newBookID()

    result, err := store.EventLog().Append(ctx, book, BookAdded{Title: "The Pragmatic Programmer", Isbn: "978-0135957059"})
    if err != nil {
        return "", err
    }
    return book, result.Err()
}
```

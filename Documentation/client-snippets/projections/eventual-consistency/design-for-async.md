```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/google/uuid"
)

type EcAsyncBookCreated struct {
    Title  string `json:"title"`
    Author string `json:"author"`
}

type EcAsyncBookInventory struct {
    ID     string `json:"id" chronicle:"key"`
    Title  string `json:"title"`
    Author string `json:"author"`
}

// Good: fire and forget. Do not wait for the projection before returning.
func createBook(ctx context.Context, store *chronicle.EventStore, title, author string) (events.SourceID, error) {
    bookID := events.SourceID(uuid.NewString())
    result, err := store.EventLog().Append(ctx, bookID, EcAsyncBookCreated{Title: title, Author: author})
    if err != nil {
        return "", err
    }
    return bookID, result.Err()
}

// Problematic: the read can run before the projection has caught up, so the instance may not exist yet.
func createBookAndReturn(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[EcAsyncBookInventory], title, author string) (readmodels.Instance[EcAsyncBookInventory], error) {
    bookID, err := createBook(ctx, store, title, author)
    if err != nil {
        return readmodels.Instance[EcAsyncBookInventory]{}, err
    }
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(bookID))
}
```

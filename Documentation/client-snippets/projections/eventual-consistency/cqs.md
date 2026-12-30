```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type EcCqsBookCreated struct {
    Title string `json:"title"`
}

type EcCqsBook struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

// Commands fire and forget; they never return projected state.
func createBook(ctx context.Context, store *chronicle.EventStore, bookID events.SourceID, title string) error {
    result, err := store.EventLog().Append(ctx, bookID, EcCqsBookCreated{Title: title})
    if err != nil {
        return err
    }
    return result.Err()
}

// Queries always read from projections.
func getBook(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[EcCqsBook], bookID events.SourceID) (readmodels.Instance[EcCqsBook], error) {
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(bookID))
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/google/uuid"
    "fmt"
)

type EcWatchBookCreated struct {
    Title  string `json:"title"`
    Author string `json:"author"`
}

type EcWatchBookInventory struct {
    ID     string `json:"id" chronicle:"key"`
    Title  string `json:"title"`
    Author string `json:"author"`
}

func createBookAndWatch(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[EcWatchBookInventory], title, author string) error {
    bookID := events.SourceID(uuid.NewString())

    // Subscribe before appending so the update is observed once the projection catches up.
    watch, err := readmodels.For(store.ReadModels(), model).Watch(ctx)
    if err != nil {
        return err
    }
    defer watch.Close()

    result, err := store.EventLog().Append(ctx, bookID, EcWatchBookCreated{Title: title, Author: author})
    if err != nil {
        return err
    }
    if err := result.Err(); err != nil {
        return err
    }
    for {
        change, err := watch.Recv()
        if err != nil {
            return err
        }
        if change.Key == readmodels.Key(bookID) && change.HasValue {
            fmt.Println(change.Value.Title)
            return nil
        }
    }
}
```

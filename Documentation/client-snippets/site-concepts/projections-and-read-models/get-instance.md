```go
import (
    "context"
    "fmt"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

func printStatus(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[BookStatus], bookID events.SourceID) error {
    instance, err := readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(bookID))
    if err != nil {
        return err
    }

    if instance.Exists {
        status := instance.Value
        holder := "on the shelf"
        if status.IsBorrowed && status.BorrowedBy != nil {
            holder = *status.BorrowedBy
        }
        fmt.Printf("%s: %s\n", status.Title, holder)
    }
    return nil
}
```

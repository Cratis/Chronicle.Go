```go
import (
    "context"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

func borrowedBooks(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[BorrowedBook]) ([]BorrowedBook, error) {
    collection, err := readmodels.For(store.ReadModels(), model).GetAll(ctx, nil)
    if err != nil {
        return nil, err
    }

    books := make([]BorrowedBook, 0, len(collection.Instances))
    for _, instance := range collection.Instances {
        books = append(books, instance.Value)
    }
    return books, nil
}
```

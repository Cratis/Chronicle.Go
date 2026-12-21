```go
import (
    "context"

    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

func booksOnLoan(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[Book]) ([]Book, error) {
    collection, err := readmodels.For(store.ReadModels(), model).GetAll(ctx, nil)
    if err != nil {
        return nil, err
    }

    var onLoan []Book
    for _, instance := range collection.Instances {
        if instance.Value.OnLoan {
            onLoan = append(onLoan, instance.Value)
        }
    }
    return onLoan, nil
}
```

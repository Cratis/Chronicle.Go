```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type GetStartedQueryBook struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

type GetStartedQueryBorrowedBook struct {
    ID         string `json:"id" chronicle:"key"`
    MemberName string `json:"memberName"`
}

func queryBooks(ctx context.Context, store *chronicle.EventStore, books readmodels.Model[GetStartedQueryBook], borrowed readmodels.Model[GetStartedQueryBorrowedBook]) (readmodels.Collection[GetStartedQueryBook], readmodels.Collection[GetStartedQueryBorrowedBook], error) {
    allBooks, err := readmodels.For(store.ReadModels(), books).GetAll(ctx, nil)
    if err != nil {
        return readmodels.Collection[GetStartedQueryBook]{}, readmodels.Collection[GetStartedQueryBorrowedBook]{}, err
    }
    allBorrowed, err := readmodels.For(store.ReadModels(), borrowed).GetAll(ctx, nil)
    return allBooks, allBorrowed, err
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type ScenariosQueryBook struct {
    ID     string `json:"id" chronicle:"key"`
    Title  string `json:"title"`
    OnLoan bool   `json:"onLoan"`
}

func getBook(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ScenariosQueryBook], bookID events.SourceID) (readmodels.Instance[ScenariosQueryBook], error) {
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(bookID))
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type GetStartedPagedBook struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

func getPage(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[GetStartedPagedBook]) ([]GetStartedPagedBook, error) {
    return readmodels.For(store.ReadModels(), model).Materialized().GetInstances(ctx, &readmodels.Window{Skip: 0, Take: 20})
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type ScenariosQueryPagedBook struct {
    ID     string `json:"id" chronicle:"key"`
    Title  string `json:"title"`
    OnLoan bool   `json:"onLoan"`
}

func getPage(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ScenariosQueryPagedBook]) ([]ScenariosQueryPagedBook, error) {
    return readmodels.For(store.ReadModels(), model).Materialized().GetInstances(ctx, &readmodels.Window{Skip: 0, Take: 20})
}
```

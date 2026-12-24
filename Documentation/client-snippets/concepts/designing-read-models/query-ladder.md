```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DesigningReadModelsCustomerListItem struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

func getEveryInstance(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[DesigningReadModelsCustomerListItem]) (readmodels.Collection[DesigningReadModelsCustomerListItem], error) {
    // Every instance in one call, read from the materialized store.
    return readmodels.For(store.ReadModels(), model).GetAll(ctx, nil)
}
```

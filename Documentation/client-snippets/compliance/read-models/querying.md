```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type ComplianceQueryEmployee struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name" chronicle:"pii"`
}

func getEmployee(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ComplianceQueryEmployee], id events.SourceID) (readmodels.Instance[ComplianceQueryEmployee], error) {
    // A protected value is returned released for an authorized reader, and empty once it has been erased.
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(id))
}
```

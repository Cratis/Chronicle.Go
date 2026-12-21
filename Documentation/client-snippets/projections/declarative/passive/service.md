```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecPassiveSvcUserSummary struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name"`
    Email string `json:"email"`
}

// A passive projection is not observed: the read model is computed from the events on demand.
func getUserSummary(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[DecPassiveSvcUserSummary], userID string) (DecPassiveSvcUserSummary, bool, error) {
    instance, err := readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(userID))
    if err != nil {
        return DecPassiveSvcUserSummary{}, false, err
    }
    return instance.Value, instance.Exists, nil
}
```

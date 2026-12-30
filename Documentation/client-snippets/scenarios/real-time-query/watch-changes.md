```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type ScenariosQueryWatchedBook struct {
    ID     string `json:"id" chronicle:"key"`
    Title  string `json:"title"`
    OnLoan bool   `json:"onLoan"`
}

func watchBooks(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ScenariosQueryWatchedBook]) error {
    subscription, err := readmodels.For(store.ReadModels(), model).Watch(ctx)
    if err != nil {
        return err
    }
    defer subscription.Close()
    for change, err := range subscription.Values() {
        if err != nil {
            return err
        }
        if change.Type == readmodels.Removed || !change.HasValue {
            continue
        }
        fmt.Printf("%s: on loan = %t\n", change.Key, change.Value.OnLoan)
    }
    return nil
}
```

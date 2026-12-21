```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type GetSAccountInfo struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

func printAccount(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[GetSAccountInfo], accountID events.SourceID) error {
    account, err := readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(accountID))
    if err != nil {
        return err
    }
    if account.Exists {
        fmt.Printf("%s: %.2f\n", account.Value.Name, account.Value.Balance)
    }
    return nil
}
```

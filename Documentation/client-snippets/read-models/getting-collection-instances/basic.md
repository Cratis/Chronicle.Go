```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type GetIAccount struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

func listAccounts(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[GetIAccount]) error {
    accounts, err := readmodels.For(store.ReadModels(), model).GetAll(ctx, nil)
    if err != nil {
        return err
    }
    for _, instance := range accounts.Instances {
        fmt.Printf("%s: %.2f\n", instance.Value.Name, instance.Value.Balance)
    }
    return nil
}
```

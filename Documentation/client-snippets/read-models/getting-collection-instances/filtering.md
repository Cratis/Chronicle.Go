```go
import (
    "cmp"
    "slices"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
    "slices"
)

type GetIFAccount struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

func highValueAccounts(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[GetIFAccount], threshold float64) ([]GetIFAccount, error) {
    accounts, err := readmodels.For(store.ReadModels(), model).GetAll(ctx, nil)
    if err != nil {
        return nil, err
    }
    var highValue []GetIFAccount
    for _, instance := range accounts.Instances {
        if instance.Value.Balance > threshold {
            highValue = append(highValue, instance.Value)
        }
    }
    slices.SortFunc(highValue, func(a, b GetIFAccount) int { return cmp.Compare(b.Balance, a.Balance) })
    fmt.Printf("Found %d high-value accounts.\n", len(highValue))
    return highValue, nil
}
```

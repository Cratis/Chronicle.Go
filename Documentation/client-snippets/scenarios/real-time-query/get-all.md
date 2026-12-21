```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type ScenariosQueryOnLoanBook struct {
    ID     string `json:"id" chronicle:"key"`
    Title  string `json:"title"`
    OnLoan bool   `json:"onLoan"`
}

func getOnLoan(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ScenariosQueryOnLoanBook]) ([]ScenariosQueryOnLoanBook, error) {
    books, err := readmodels.For(store.ReadModels(), model).GetAll(ctx, nil)
    if err != nil {
        return nil, err
    }
    var onLoan []ScenariosQueryOnLoanBook
    for _, instance := range books.Instances {
        if instance.Value.OnLoan {
            onLoan = append(onLoan, instance.Value)
        }
    }
    return onLoan, nil
}
```

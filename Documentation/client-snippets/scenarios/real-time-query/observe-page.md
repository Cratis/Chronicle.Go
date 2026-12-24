```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type ScenariosQueryLiveBook struct {
    ID     string `json:"id" chronicle:"key"`
    Title  string `json:"title"`
    OnLoan bool   `json:"onLoan"`
}

func subscribeToPage(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ScenariosQueryLiveBook], updateView func([]ScenariosQueryLiveBook)) (*readmodels.Subscription[[]ScenariosQueryLiveBook], error) {
    subscription, err := readmodels.For(store.ReadModels(), model).Materialized().ObserveInstances(ctx, &readmodels.Window{Take: 50})
    if err != nil {
        return nil, err
    }
    go func() {
        for books, err := range subscription.Values() {
            if err != nil {
                return
            }
            updateView(books)
        }
    }()
    return subscription, nil
}
```

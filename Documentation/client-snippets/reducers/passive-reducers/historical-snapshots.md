```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type PrHAmountRecorded struct {
    Amount float64 `json:"amount"`
}

type PrHAccountBalance struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance"`
}

func registerPassiveAccountBalance(registry *chronicle.Registry) (readmodels.Model[PrHAccountBalance], error) {
    return chronicle.RegisterReadModel[PrHAccountBalance](registry, readmodels.Passive())
}

// Folds only the first eventCount events of every instance, to see the state at that point in history.
func balancesFromPrefix(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[PrHAccountBalance], eventCount events.Count) (readmodels.Collection[PrHAccountBalance], error) {
    return readmodels.For(store.ReadModels(), model).GetAll(ctx, &eventCount)
}
```

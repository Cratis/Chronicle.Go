```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type PrHistRecorded struct {
    Amount float64 `json:"amount"`
}

type PrHistModel struct {
    ID    string  `json:"id" chronicle:"key"`
    Total float64 `json:"total"`
}

type PrHistReducer struct{}

func (PrHistReducer) Recorded(event PrHistRecorded, current *PrHistModel, ec events.Context) *PrHistModel {
    next := PrHistModel{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Total += event.Amount
    return &next
}

func registerPrHist(registry *chronicle.Registry) (readmodels.Model[PrHistModel], error) {
    if _, err := chronicle.RegisterEvent[PrHistRecorded](registry, events.WithID("pr-hist-recorded")); err != nil {
        return readmodels.Model[PrHistModel]{}, err
    }
    model, err := chronicle.RegisterReadModel[PrHistModel](registry, readmodels.Passive())
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[PrHistReducer](registry, model, func() PrHistReducer { return PrHistReducer{} })
}

// Folds only the first eventCount events of every instance, to see the state at that point in history.
func balancesFromPrefix(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[PrHistModel], eventCount events.Count) (readmodels.Collection[PrHistModel], error) {
    return readmodels.For(store.ReadModels(), model).GetAll(ctx, &eventCount)
}
```

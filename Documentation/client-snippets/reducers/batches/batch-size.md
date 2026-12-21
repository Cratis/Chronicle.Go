```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
    "github.com/cratis/chronicle.go/observation"
)

type BtAStockReceived struct {
    Quantity int32 `json:"quantity"`
}

type BtAStockShipped struct {
    Quantity int32 `json:"quantity"`
}

type BtAStockLevel struct {
    ID       string `json:"id" chronicle:"key"`
    Quantity int32  `json:"quantity"`
}

type btAStockLevelFolds struct{}

// The kernel decides how many events a page holds; the client bounds how many event sources fold at once.
func (btAStockLevelFolds) Reduce(batch *observation.EventBatch, current *BtAStockLevel) *BtAStockLevel {
    next := BtAStockLevel{}
    if current != nil {
        next = *current
    }
    for _, item := range batch.All() {
        switch event := item.Event.(type) {
        case BtAStockReceived:
            next.Quantity += event.Quantity
        case BtAStockShipped:
            next.Quantity -= event.Quantity
        }
    }
    return &next
}

func registerBtAStockLevel(registry *chronicle.Registry) (readmodels.Model[BtAStockLevel], error) {
    if _, err := chronicle.RegisterEvent[BtAStockReceived](registry, events.WithID("bt-a-stock-received")); err != nil {
        return readmodels.Model[BtAStockLevel]{}, err
    }
    if _, err := chronicle.RegisterEvent[BtAStockShipped](registry, events.WithID("bt-a-stock-shipped")); err != nil {
        return readmodels.Model[BtAStockLevel]{}, err
    }
    model, err := chronicle.RegisterReadModel[BtAStockLevel](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[btAStockLevelFolds](registry, model, func() btAStockLevelFolds { return btAStockLevelFolds{} },
        reducers.WithBatchMethod("Reduce",
            observation.Observes[BtAStockReceived](),
            observation.Observes[BtAStockShipped]()),
        // The event sources of one page fold at most two at a time.
        reducers.WithMaxConcurrency(2))
}
```

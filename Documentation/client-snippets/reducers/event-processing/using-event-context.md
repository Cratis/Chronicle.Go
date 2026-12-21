```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EpCContextOrderPlaced struct {
    OrderID string  `json:"orderId"`
    Amount  float64 `json:"amount"`
}

type EpCOrderSummaryWithContext struct {
    ID            string    `json:"id" chronicle:"key"`
    OrderID       string    `json:"orderId"`
    Total         float64   `json:"total"`
    PlacedAt      time.Time `json:"placedAt"`
    PlacedBy      string    `json:"placedBy"`
    CorrelationID string    `json:"correlationId"`
}

func registerEpCOrderSummaryWithContextReducer(registry *chronicle.Registry) (readmodels.Model[EpCOrderSummaryWithContext], error) {
    if _, err := chronicle.RegisterEvent[EpCContextOrderPlaced](registry, events.WithID("ep-c-context-order-placed")); err != nil {
        return readmodels.Model[EpCOrderSummaryWithContext]{}, err
    }
    m, err := chronicle.RegisterReadModel[EpCOrderSummaryWithContext](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep-c-order-summary-with-context", []reducers.Handler{
        reducers.On(func(_ context.Context, event EpCContextOrderPlaced, _ *EpCOrderSummaryWithContext, ec events.Context) (*EpCOrderSummaryWithContext, error) {
            return &EpCOrderSummaryWithContext{
                ID:            string(ec.SourceID),
                OrderID:       event.OrderID,
                Total:         event.Amount,
                PlacedAt:      ec.Occurred,
                PlacedBy:      ec.CausedBy.Name,
                CorrelationID: ec.CorrelationID.String(),
            }, nil
        }),
    })
    return m, err
}
```

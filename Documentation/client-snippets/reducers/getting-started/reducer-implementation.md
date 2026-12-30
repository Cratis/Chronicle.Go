```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type GsOrderCreated struct {
    OrderID string `json:"orderId"`
}

type GsItemAddedToOrder struct {
    Price    float64 `json:"price"`
    Quantity int32   `json:"quantity"`
}

type GsItemRemovedFromOrder struct {
    Price    float64 `json:"price"`
    Quantity int32   `json:"quantity"`
}

type GsOrderSummary struct {
    ID          string    `json:"id" chronicle:"key"`
    OrderID     string    `json:"orderId"`
    TotalAmount float64   `json:"totalAmount"`
    ItemCount   int32     `json:"itemCount"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func registerGsOrderSummaryReducer(registry *chronicle.Registry) (readmodels.Model[GsOrderSummary], error) {
    if _, err := chronicle.RegisterEvent[GsOrderCreated](registry, events.WithID("gs-order-created")); err != nil {
        return readmodels.Model[GsOrderSummary]{}, err
    }
    if _, err := chronicle.RegisterEvent[GsItemAddedToOrder](registry, events.WithID("gs-item-added-to-order")); err != nil {
        return readmodels.Model[GsOrderSummary]{}, err
    }
    if _, err := chronicle.RegisterEvent[GsItemRemovedFromOrder](registry, events.WithID("gs-item-removed-from-order")); err != nil {
        return readmodels.Model[GsOrderSummary]{}, err
    }
    m, err := chronicle.RegisterReadModel[GsOrderSummary](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "order-summary", []reducers.Handler{
        reducers.On(func(_ context.Context, event GsOrderCreated, _ *GsOrderSummary, ec events.Context) (*GsOrderSummary, error) {
            return &GsOrderSummary{ID: string(ec.SourceID), OrderID: event.OrderID, LastUpdated: ec.Occurred}, nil
        }),
        reducers.On(func(_ context.Context, event GsItemAddedToOrder, cur *GsOrderSummary, ec events.Context) (*GsOrderSummary, error) {
            if cur == nil {
                return nil, nil
            }
            next := *cur
            next.TotalAmount += event.Price * float64(event.Quantity)
            next.ItemCount += event.Quantity
            next.LastUpdated = ec.Occurred
            return &next, nil
        }),
        reducers.On(func(_ context.Context, event GsItemRemovedFromOrder, cur *GsOrderSummary, ec events.Context) (*GsOrderSummary, error) {
            if cur == nil {
                return nil, nil
            }
            next := *cur
            next.TotalAmount -= event.Price * float64(event.Quantity)
            next.ItemCount -= event.Quantity
            next.LastUpdated = ec.Occurred
            return &next, nil
        }),
    })
    return m, err
}
```

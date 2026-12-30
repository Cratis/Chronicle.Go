```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EpAOrderCreatedForStatus struct {
    OrderID string `json:"orderId"`
}

type EpAOrderPaid struct {
    OrderID string `json:"orderId"`
}

type EpAOrderShipped struct {
    OrderID string `json:"orderId"`
}

type EpAOrderDelivered struct {
    OrderID string `json:"orderId"`
}

type EpAOrderCancelled struct {
    OrderID string `json:"orderId"`
}

type EpAOrderStatus struct {
    ID          string    `json:"id" chronicle:"key"`
    State       string    `json:"state"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func registerEpAOrderStatusReducer(registry *chronicle.Registry) (readmodels.Model[EpAOrderStatus], error) {
    if _, err := chronicle.RegisterEvent[EpAOrderCreatedForStatus](registry, events.WithID("ep-a-order-created-for-status")); err != nil {
        return readmodels.Model[EpAOrderStatus]{}, err
    }
    if _, err := chronicle.RegisterEvent[EpAOrderPaid](registry, events.WithID("ep-a-order-paid")); err != nil {
        return readmodels.Model[EpAOrderStatus]{}, err
    }
    if _, err := chronicle.RegisterEvent[EpAOrderShipped](registry, events.WithID("ep-a-order-shipped")); err != nil {
        return readmodels.Model[EpAOrderStatus]{}, err
    }
    if _, err := chronicle.RegisterEvent[EpAOrderDelivered](registry, events.WithID("ep-a-order-delivered")); err != nil {
        return readmodels.Model[EpAOrderStatus]{}, err
    }
    if _, err := chronicle.RegisterEvent[EpAOrderCancelled](registry, events.WithID("ep-a-order-cancelled")); err != nil {
        return readmodels.Model[EpAOrderStatus]{}, err
    }
    m, err := chronicle.RegisterReadModel[EpAOrderStatus](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep-a-order-status", []reducers.Handler{
        reducers.On(func(_ context.Context, _ EpAOrderCreatedForStatus, _ *EpAOrderStatus, ec events.Context) (*EpAOrderStatus, error) {
            return &EpAOrderStatus{ID: string(ec.SourceID), State: "Created", LastUpdated: ec.Occurred}, nil
        }),
        reducers.On(func(_ context.Context, _ EpAOrderPaid, cur *EpAOrderStatus, ec events.Context) (*EpAOrderStatus, error) {
            if cur == nil {
                return nil, nil
            }
            next := *cur
            next.State = "Paid"
            next.LastUpdated = ec.Occurred
            return &next, nil
        }),
        reducers.On(func(_ context.Context, _ EpAOrderShipped, cur *EpAOrderStatus, ec events.Context) (*EpAOrderStatus, error) {
            if cur == nil {
                return nil, nil
            }
            next := *cur
            next.State = "Shipped"
            next.LastUpdated = ec.Occurred
            return &next, nil
        }),
        reducers.On(func(_ context.Context, _ EpAOrderDelivered, cur *EpAOrderStatus, ec events.Context) (*EpAOrderStatus, error) {
            if cur == nil {
                return nil, nil
            }
            next := *cur
            next.State = "Delivered"
            next.LastUpdated = ec.Occurred
            return &next, nil
        }),
        reducers.On(func(_ context.Context, _ EpAOrderCancelled, cur *EpAOrderStatus, ec events.Context) (*EpAOrderStatus, error) {
            if cur == nil {
                return nil, nil
            }
            next := *cur
            next.State = "Cancelled"
            next.LastUpdated = ec.Occurred
            return &next, nil
        }),
    })
    return m, err
}
```

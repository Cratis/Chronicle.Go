```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecFESOrderCreated struct {
    OrderNumber string  `json:"orderNumber"`
    CustomerID  string  `json:"customerID"`
    TotalAmount float64 `json:"totalAmount"`
}

type DecFESOrderUpdated struct {
    OrderNumber    string  `json:"orderNumber"`
    NewTotalAmount float64 `json:"newTotalAmount"`
}

type DecFESOrderShipped struct {
    OrderNumber string    `json:"orderNumber"`
    ShippedAt   time.Time `json:"shippedAt"`
}

type DecFESOrder struct {
    ID          string  `json:"id" chronicle:"key"`
    OrderNumber string  `json:"orderNumber"`
    CustomerID  string  `json:"customerID"`
    TotalAmount float64 `json:"totalAmount"`
}

func decFESOrder(
    model readmodels.Model[DecFESOrder],
    orderCreated events.Type[DecFESOrderCreated],
    orderUpdated events.Type[DecFESOrderUpdated],
    orderShipped events.Type[DecFESOrderShipped],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("from-event-sequence-basic", model,
        projections.WithEventSequence(events.SequenceID("order-management")))
    projections.From(builder, orderCreated, nil)
    projections.From(builder, orderUpdated, nil)
    projections.From(builder, orderShipped, nil)
    return builder.Build()
}
```

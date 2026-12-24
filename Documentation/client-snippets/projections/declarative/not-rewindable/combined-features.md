```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecNRCombinedOrderReceived struct {
    OrderID string `json:"orderId"`
}

type DecNRCombinedOrderProcessing struct {
    OrderID string `json:"orderId"`
}

type DecNRCombinedOrderCompleted struct {
    OrderID string `json:"orderId"`
}

type DecNRCombinedOrderStatus struct {
    ID            string    `json:"id" chronicle:"key"`
    Status        string    `json:"status"`
    LastUpdatedAt time.Time `json:"lastUpdatedAt"`
}

func decNRCombinedOrderStatus(
    model readmodels.Model[DecNRCombinedOrderStatus],
    orderReceived events.Type[DecNRCombinedOrderReceived],
    orderProcessing events.Type[DecNRCombinedOrderProcessing],
    orderCompleted events.Type[DecNRCombinedOrderCompleted],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("not-rewindable-combined-features", model,
        projections.NotRewindable(),
        projections.WithEventSequence(events.SequenceID("order-processing")),
        projections.Passive())
    projections.Every(builder, func(every *projections.EveryBuilder[DecNRCombinedOrderStatus]) {
        projections.EveryContext(every, projections.Path[DecNRCombinedOrderStatus, time.Time]("lastUpdatedAt"), "occurred")
    })
    projections.From(builder, orderReceived, func(from *projections.FromBuilder[DecNRCombinedOrderStatus, DecNRCombinedOrderReceived]) {
        projections.Value(from, projections.Path[DecNRCombinedOrderStatus, string]("status"), "RECEIVED")
    })
    projections.From(builder, orderProcessing, func(from *projections.FromBuilder[DecNRCombinedOrderStatus, DecNRCombinedOrderProcessing]) {
        projections.Value(from, projections.Path[DecNRCombinedOrderStatus, string]("status"), "PROCESSING")
    })
    projections.From(builder, orderCompleted, func(from *projections.FromBuilder[DecNRCombinedOrderStatus, DecNRCombinedOrderCompleted]) {
        projections.Value(from, projections.Path[DecNRCombinedOrderStatus, string]("status"), "COMPLETED")
    })
    return builder.Build()
}
```

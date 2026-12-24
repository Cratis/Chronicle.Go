```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclAllSpecificOrderCreated struct {
    OrderNumber string `json:"orderNumber"`
}

type DeclAllSpecificOrderShipped struct {
    TrackingNumber string `json:"trackingNumber"`
}

type DeclAllSpecificOrder struct {
    ID           string    `json:"id" chronicle:"key"`
    OrderNumber  string    `json:"orderNumber"`
    Status       string    `json:"status"`
    LastModified time.Time `json:"lastModified"`
}

func declAllSpecificOrder(
    model readmodels.Model[DeclAllSpecificOrder],
    orderCreated events.Type[DeclAllSpecificOrderCreated],
    orderShipped events.Type[DeclAllSpecificOrderShipped],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("with-specific-mappings-declallspecific", model)
    projections.All(builder, func(every *projections.EveryBuilder[DeclAllSpecificOrder]) {
        projections.EveryContext(every, projections.Path[DeclAllSpecificOrder, time.Time]("lastModified"), "occurred")
    })
    projections.From(builder, orderCreated, func(from *projections.FromBuilder[DeclAllSpecificOrder, DeclAllSpecificOrderCreated]) {
        projections.Value(from, projections.Path[DeclAllSpecificOrder, string]("status"), "Placed")
    })
    projections.From(builder, orderShipped, func(from *projections.FromBuilder[DeclAllSpecificOrder, DeclAllSpecificOrderShipped]) {
        projections.Value(from, projections.Path[DeclAllSpecificOrder, string]("status"), "Shipped")
    })
    return builder.Build()
}
```

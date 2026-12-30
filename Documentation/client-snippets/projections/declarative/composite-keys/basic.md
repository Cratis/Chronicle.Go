```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type CompositeOrderKey struct {
    CustomerID  string `json:"customerId"`
    OrderNumber string `json:"orderNumber"`
}

type CompositeOrderCreated struct {
    CustomerID   string    `json:"customerId"`
    OrderNumber  string    `json:"orderNumber"`
    CustomerName string    `json:"customerName"`
    OrderDate    time.Time `json:"orderDate"`
}

type CompositeOrderShipped struct {
    CustomerID  string    `json:"customerId"`
    OrderNumber string    `json:"orderNumber"`
    ShippedDate time.Time `json:"shippedDate"`
}

type CompositeOrder struct {
    ID           string     `json:"id" chronicle:"key"`
    CustomerName string     `json:"customerName"`
    OrderDate    time.Time  `json:"orderDate"`
    ShippedDate  *time.Time `json:"shippedDate"`
}

func compositeOrderKey[E any]() projections.FromOption {
    return projections.UsingCompositeKey(func(key *projections.CompositeKeyBuilder[CompositeOrderKey, E]) {
        projections.KeyPart(key, projections.Path[CompositeOrderKey, string]("customerId"), projections.Path[E, string]("customerId"))
        projections.KeyPart(key, projections.Path[CompositeOrderKey, string]("orderNumber"), projections.Path[E, string]("orderNumber"))
    })
}

func compositeOrder(
    model readmodels.Model[CompositeOrder],
    created events.Type[CompositeOrderCreated],
    shipped events.Type[CompositeOrderShipped],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("composite-order", model)
    projections.From(builder, created, nil, compositeOrderKey[CompositeOrderCreated]())
    projections.From(builder, shipped, nil, compositeOrderKey[CompositeOrderShipped]())
    return builder.Build()
}
```

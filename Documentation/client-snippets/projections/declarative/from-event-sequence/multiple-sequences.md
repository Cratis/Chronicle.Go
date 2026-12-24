```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecFESMultiOrderCreated struct {
    OrderNumber string `json:"orderNumber"`
}

type DecFESMultiOrder struct {
    ID          string `json:"id" chronicle:"key"`
    OrderNumber string `json:"orderNumber"`
    Status      string `json:"status"`
}

type DecFESMultiPackageCreated struct {
    PackageID string `json:"packageId"`
}

type DecFESMultiPackageShipped struct {
    PackageID string    `json:"packageId"`
    ShippedAt time.Time `json:"shippedAt"`
}

type DecFESMultiPackageDelivered struct {
    PackageID   string    `json:"packageId"`
    DeliveredAt time.Time `json:"deliveredAt"`
}

type DecFESMultiShipping struct {
    ID          string     `json:"id" chronicle:"key"`
    PackageID   string     `json:"packageId"`
    ShippedAt   *time.Time `json:"shippedAt"`
    DeliveredAt *time.Time `json:"deliveredAt"`
}

func decFESMultiProjections(
    orders readmodels.Model[DecFESMultiOrder],
    shipping readmodels.Model[DecFESMultiShipping],
    orderCreated events.Type[DecFESMultiOrderCreated],
    packageCreated events.Type[DecFESMultiPackageCreated],
    packageShipped events.Type[DecFESMultiPackageShipped],
    packageDelivered events.Type[DecFESMultiPackageDelivered],
) ([]projections.Declaration, error) {
    // Projection for order management events.
    orderBuilder := projections.NewBuilder("orders-from-order-management", orders, projections.WithEventSequence(events.SequenceID("order-management")))
    projections.From(orderBuilder, orderCreated, func(from *projections.FromBuilder[DecFESMultiOrder, DecFESMultiOrderCreated]) {
        projections.Value(from, projections.Path[DecFESMultiOrder, string]("status"), "Created")
    })
    orderDeclaration, err := orderBuilder.Build()
    if err != nil {
        return nil, err
    }

    // Projection for shipping events from a different sequence.
    shippingBuilder := projections.NewBuilder("shipping-from-shipping-management", shipping, projections.WithEventSequence(events.SequenceID("shipping-management")))
    projections.From(shippingBuilder, packageCreated, nil)
    projections.From(shippingBuilder, packageShipped, nil)
    projections.From(shippingBuilder, packageDelivered, nil)
    shippingDeclaration, err := shippingBuilder.Build()
    if err != nil {
        return nil, err
    }
    return []projections.Declaration{orderDeclaration, shippingDeclaration}, nil
}
```

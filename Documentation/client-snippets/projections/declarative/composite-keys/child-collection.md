```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type CompositeOrderKey struct {
    CustomerID  string `json:"customerId"`
    OrderNumber string `json:"orderNumber"`
}

type CompositeItemKey struct {
    ProductID string `json:"productId"`
    Variant   string `json:"variant"`
}

type CompositeOrderCreatedForItems struct {
    CustomerID  string `json:"customerId"`
    OrderNumber string `json:"orderNumber"`
}

type CompositeItemAddedToOrder struct {
    CustomerID  string `json:"customerId"`
    OrderNumber string `json:"orderNumber"`
    ProductID   string `json:"productId"`
    Variant     string `json:"variant"`
    Quantity    int32  `json:"quantity"`
}

type CompositeOrderItem struct {
    ID        string `json:"id"`
    ProductID string `json:"productId"`
    Variant   string `json:"variant"`
    Quantity  int32  `json:"quantity"`
}

type CompositeOrderWithItems struct {
    ID         string               `json:"id" chronicle:"key"`
    OrderItems []CompositeOrderItem `json:"orderItems"`
}

func compositeOrderWithItems(
    model readmodels.Model[CompositeOrderWithItems],
    created events.Type[CompositeOrderCreatedForItems],
    added events.Type[CompositeItemAddedToOrder],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("composite-order-items", model)
    projections.From(builder, created, nil, projections.UsingCompositeKey(func(key *projections.CompositeKeyBuilder[CompositeOrderKey, CompositeOrderCreatedForItems]) {
        projections.KeyPart(key, projections.Path[CompositeOrderKey, string]("customerId"), projections.Path[CompositeOrderCreatedForItems, string]("customerId"))
        projections.KeyPart(key, projections.Path[CompositeOrderKey, string]("orderNumber"), projections.Path[CompositeOrderCreatedForItems, string]("orderNumber"))
    }))
    projections.Children(builder, projections.Path[CompositeOrderWithItems, []CompositeOrderItem]("orderItems"), func(items *projections.Builder[CompositeOrderItem]) {
        projections.From(items, added, nil,
            projections.UsingCompositeParentKey(func(key *projections.CompositeKeyBuilder[CompositeOrderKey, CompositeItemAddedToOrder]) {
                projections.KeyPart(key, projections.Path[CompositeOrderKey, string]("customerId"), projections.Path[CompositeItemAddedToOrder, string]("customerId"))
                projections.KeyPart(key, projections.Path[CompositeOrderKey, string]("orderNumber"), projections.Path[CompositeItemAddedToOrder, string]("orderNumber"))
            }),
            projections.UsingCompositeKey(func(key *projections.CompositeKeyBuilder[CompositeItemKey, CompositeItemAddedToOrder]) {
                projections.KeyPart(key, projections.Path[CompositeItemKey, string]("productId"), projections.Path[CompositeItemAddedToOrder, string]("productId"))
                projections.KeyPart(key, projections.Path[CompositeItemKey, string]("variant"), projections.Path[CompositeItemAddedToOrder, string]("variant"))
            }))
    }, projections.IdentifiedBy(projections.Path[CompositeOrderItem, string]("id")))
    return builder.Build()
}
```

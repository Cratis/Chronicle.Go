```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclEveryChildrenOrderCreated struct {
    OrderNumber string `json:"orderNumber"`
}

type DeclEveryChildrenItemAdded struct {
    OrderID     string `json:"orderID"`
    ProductID   string `json:"productID"`
    ProductName string `json:"productName"`
    Quantity    int32  `json:"quantity"`
}

type DeclEveryChildrenItemQuantityChanged struct {
    OrderID   string `json:"orderID"`
    ProductID string `json:"productID"`
    Quantity  int32  `json:"quantity"`
}

type DeclEveryChildrenOrderItem struct {
    ProductID   string `json:"productID"`
    ProductName string `json:"productName"`
    Quantity    int32  `json:"quantity"`
}

type DeclEveryChildrenOrder struct {
    ID           string                   `json:"id" chronicle:"key"`
    OrderNumber  string                   `json:"orderNumber"`
    LastModified time.Time                `json:"lastModified"`
    Items        []DeclEveryChildrenOrderItem `json:"items"`
}

func declEveryChildrenOrder(
    model readmodels.Model[DeclEveryChildrenOrder],
    created events.Type[DeclEveryChildrenOrderCreated],
    added events.Type[DeclEveryChildrenItemAdded],
    changed events.Type[DeclEveryChildrenItemQuantityChanged],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("every-with-children", model)
    projections.From(builder, created, nil)
    projections.Every(builder, func(every *projections.EveryBuilder[DeclEveryChildrenOrder]) {
        projections.EveryContext(every, projections.Path[DeclEveryChildrenOrder, time.Time]("lastModified"), "occurred")
        // Child events also run the Every mapping; call every.IncludeChildren(false) to leave them out.
        every.IncludeChildren(true)
    })
    projections.Children(builder, projections.Path[DeclEveryChildrenOrder, []DeclEveryChildrenOrderItem]("items"), func(items *projections.Builder[DeclEveryChildrenOrderItem]) {
        projections.From(items, added, nil,
            projections.UsingKey(projections.Path[DeclEveryChildrenItemAdded, string]("productId")),
            projections.UsingParentKey(projections.Path[DeclEveryChildrenItemAdded, string]("orderId")))
        projections.From(items, changed, nil,
            projections.UsingKey(projections.Path[DeclEveryChildrenItemQuantityChanged, string]("productId")),
            projections.UsingParentKey(projections.Path[DeclEveryChildrenItemQuantityChanged, string]("orderId")))
    }, projections.IdentifiedBy(projections.Path[DeclEveryChildrenOrderItem, string]("productId")))
    return builder.Build()
}
```

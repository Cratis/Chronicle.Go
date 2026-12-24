```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChFullOrderCreated struct {
    CustomerName string `json:"customerName"`
}

type MbChFullLineItemAdded struct {
    ItemID          string  `json:"itemId"`
    ProductName     string  `json:"productName"`
    InitialQuantity int32   `json:"initialQuantity"`
    UnitPrice       float64 `json:"unitPrice"`
}

type MbChFullQuantityAdjusted struct {
    ItemID      string `json:"itemId"`
    NewQuantity int32  `json:"newQuantity"`
}

type MbChFullLineItemRemoved struct {
    ItemID string `json:"itemId"`
}

type MbChFullOrderLine struct {
    ID          string  `json:"id" chronicle:"key"`
    ProductName string  `json:"productName"`
    Quantity    int32   `json:"quantity" chronicle:"set(MbChFullLineItemAdded,from=initialQuantity);set(MbChFullQuantityAdjusted,from=newQuantity)"`
    UnitPrice   float64 `json:"unitPrice"`
}

type MbChFullOrder struct {
    ID       string              `json:"id" chronicle:"key"`
    Customer string              `json:"customer" chronicle:"set(MbChFullOrderCreated,from=customerName)"`
    Lines    []MbChFullOrderLine `json:"lines" chronicle:"children(MbChFullLineItemAdded,key=itemId,identified-by=id);remove(MbChFullLineItemRemoved,key=itemId)"`
}

func registerMbChFullOrder(registry *chronicle.Registry) (readmodels.Model[MbChFullOrder], error) {
    orderCreated, err := chronicle.RegisterEvent[MbChFullOrderCreated](registry, events.WithID("mb-ch-full-order-created"))
    if err != nil {
        return readmodels.Model[MbChFullOrder]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChFullLineItemAdded](registry, events.WithID("mb-ch-full-line-item-added"))
    if err != nil {
        return readmodels.Model[MbChFullOrder]{}, err
    }
    quantityAdjusted, err := chronicle.RegisterEvent[MbChFullQuantityAdjusted](registry, events.WithID("mb-ch-full-quantity-adjusted"))
    if err != nil {
        return readmodels.Model[MbChFullOrder]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChFullLineItemRemoved](registry, events.WithID("mb-ch-full-line-item-removed"))
    if err != nil {
        return readmodels.Model[MbChFullOrder]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChFullOrder](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(orderCreated),
        projections.WithNodes(projections.Node[MbChFullOrderLine](
            projections.FromEvent(quantityAdjusted, projections.UsingKey(projections.Path[MbChFullQuantityAdjusted, string]("itemId")))))))
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type TgPr5ProductRegistered struct {
    ProductID       string  `json:"productId"`
    Name            string  `json:"name"`
    QuantityInStock int32   `json:"quantityInStock"`
    UnitPrice       float64 `json:"unitPrice"`
}

type TgPr5ProductInventory struct {
    ProductID       string  `json:"productId" chronicle:"key"`
    Name            string  `json:"name"`
    QuantityInStock int32   `json:"quantityInStock"`
    UnitPrice       float64 `json:"unitPrice"`
}

func registerTgPr5ProductInventory(registry *chronicle.Registry) (readmodels.Model[TgPr5ProductInventory], error) {
    productRegistered, err := chronicle.RegisterEvent[TgPr5ProductRegistered](registry, events.WithID("tg-pr5-product-registered"))
    if err != nil {
        return readmodels.Model[TgPr5ProductInventory]{}, err
    }
    model, err := chronicle.RegisterReadModel[TgPr5ProductInventory](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(productRegistered, projections.UsingKey(projections.Path[TgPr5ProductRegistered, string]("productId"))),
        projections.WithLabels("Inventory", "Operations")))
}
```

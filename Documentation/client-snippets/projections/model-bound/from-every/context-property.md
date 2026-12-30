```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbFE3InventoryProductRegistered struct {
    ProductName string `json:"productName"`
}

type MbFE3InventoryItemsAdjusted struct {
    Quantity int32 `json:"quantity"`
}

type MbFE3InventoryStatus struct {
    ID          string    `json:"id" chronicle:"key"`
    ProductName string    `json:"productName"`
    LastUpdated time.Time `json:"lastUpdated" chronicle:"every(context=occurred)"`
}

func registerMbFE3InventoryStatus(registry *chronicle.Registry) (readmodels.Model[MbFE3InventoryStatus], error) {
    inventoryProductRegistered, err := chronicle.RegisterEvent[MbFE3InventoryProductRegistered](registry, events.WithID("mb-f-e3-inventory-product-registered"))
    if err != nil {
        return readmodels.Model[MbFE3InventoryStatus]{}, err
    }
    inventoryItemsAdjusted, err := chronicle.RegisterEvent[MbFE3InventoryItemsAdjusted](registry, events.WithID("mb-f-e3-inventory-items-adjusted"))
    if err != nil {
        return readmodels.Model[MbFE3InventoryStatus]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbFE3InventoryStatus](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(inventoryProductRegistered),
        projections.FromEvent(inventoryItemsAdjusted)))
}
```

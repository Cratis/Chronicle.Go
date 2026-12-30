```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCnt2ItemCreated struct {
    Name            string `json:"name"`
    InitialQuantity int32  `json:"initialQuantity"`
}

type MbCnt2ItemRestocked struct{}

type MbCnt2ItemSold struct{}

type MbCnt2InventoryItem struct {
    ItemID       string `json:"itemId" chronicle:"key"`
    Name         string `json:"name" chronicle:"set(MbCnt2ItemCreated,from=name)"`
    Quantity     int32  `json:"quantity" chronicle:"set(MbCnt2ItemCreated,from=initialQuantity);increment(MbCnt2ItemRestocked);decrement(MbCnt2ItemSold)"`
    RestockCount int32  `json:"restockCount" chronicle:"count(MbCnt2ItemRestocked)"`
    SalesCount   int32  `json:"salesCount" chronicle:"count(MbCnt2ItemSold)"`
}

func registerMbCnt2InventoryItem(registry *chronicle.Registry) (readmodels.Model[MbCnt2InventoryItem], error) {
    _, err := chronicle.RegisterEvent[MbCnt2ItemCreated](registry, events.WithID("mb-cnt2-item-created"))
    if err != nil {
        return readmodels.Model[MbCnt2InventoryItem]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCnt2ItemRestocked](registry, events.WithID("mb-cnt2-item-restocked"))
    if err != nil {
        return readmodels.Model[MbCnt2InventoryItem]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCnt2ItemSold](registry, events.WithID("mb-cnt2-item-sold"))
    if err != nil {
        return readmodels.Model[MbCnt2InventoryItem]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCnt2InventoryItem](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

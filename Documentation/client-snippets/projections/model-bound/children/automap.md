```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChAutoLineItemAdded struct {
    ItemID      string  `json:"itemId"`
    ProductName string  `json:"productName"`
    Quantity    int32   `json:"quantity"`
    Price       float64 `json:"price"`
}

type MbChAutoLineItem struct {
    ID          string  `json:"id" chronicle:"key"`
    ProductName string  `json:"productName"`
    Quantity    int32   `json:"quantity"`
    Price       float64 `json:"price"`
}

type MbChAutoOrder struct {
    OrderID string             `json:"orderId" chronicle:"key"`
    Items   []MbChAutoLineItem `json:"items" chronicle:"children(MbChAutoLineItemAdded,key=itemId,identified-by=id)"`
}

func registerMbChAutoOrder(registry *chronicle.Registry) (readmodels.Model[MbChAutoOrder], error) {
    _, err := chronicle.RegisterEvent[MbChAutoLineItemAdded](registry, events.WithID("mb-ch-auto-line-item-added"))
    if err != nil {
        return readmodels.Model[MbChAutoOrder]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChAutoOrder](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

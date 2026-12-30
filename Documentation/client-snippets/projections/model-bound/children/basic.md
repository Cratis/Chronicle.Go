```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChBasicLineItemAdded struct {
    ItemID      string  `json:"itemId"`
    ProductName string  `json:"productName"`
    Quantity    int32   `json:"quantity"`
    Price       float64 `json:"price"`
}

type MbChBasicLineItem struct {
    ID          string  `json:"id" chronicle:"key"`
    ProductName string  `json:"productName"`
    Quantity    int32   `json:"quantity"`
    Price       float64 `json:"price"`
}

type MbChBasicOrder struct {
    OrderID string              `json:"orderId" chronicle:"key"`
    Items   []MbChBasicLineItem `json:"items" chronicle:"children(MbChBasicLineItemAdded,key=itemId,identified-by=id)"`
}

func registerMbChBasicOrder(registry *chronicle.Registry) (readmodels.Model[MbChBasicOrder], error) {
    _, err := chronicle.RegisterEvent[MbChBasicLineItemAdded](registry, events.WithID("mb-ch-basic-line-item-added"))
    if err != nil {
        return readmodels.Model[MbChBasicOrder]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChBasicOrder](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

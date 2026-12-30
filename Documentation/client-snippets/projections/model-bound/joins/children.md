```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbJ2LineItemAdded struct {
    ProductID string `json:"productId"`
    Quantity  int32  `json:"quantity"`
}

type MbJ2ProductUpdated struct {
    ProductName  string  `json:"productName"`
    CurrentPrice float64 `json:"currentPrice"`
}

type MbJ2OrderLine struct {
    ProductID   string  `json:"productId" chronicle:"key"`
    Quantity    int32   `json:"quantity" chronicle:"set(MbJ2LineItemAdded,from=quantity)"`
    ProductName string  `json:"productName" chronicle:"join(MbJ2ProductUpdated,from=productName)"`
    Price       float64 `json:"price" chronicle:"join(MbJ2ProductUpdated,from=currentPrice)"`
}

type MbJ2Order struct {
    OrderID string          `json:"orderId" chronicle:"key"`
    Lines   []MbJ2OrderLine `json:"lines" chronicle:"children(MbJ2LineItemAdded,key=productId,identified-by=productId)"`
}

func registerMbJ2Order(registry *chronicle.Registry) (readmodels.Model[MbJ2Order], error) {
    _, err := chronicle.RegisterEvent[MbJ2LineItemAdded](registry, events.WithID("mb-j2-line-item-added"))
    if err != nil {
        return readmodels.Model[MbJ2Order]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ2ProductUpdated](registry, events.WithID("mb-j2-product-updated"))
    if err != nil {
        return readmodels.Model[MbJ2Order]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbJ2Order](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

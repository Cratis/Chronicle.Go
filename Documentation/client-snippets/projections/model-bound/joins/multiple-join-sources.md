```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbJ3LineItemAdded struct {
    ProductID string `json:"productId"`
}

type MbJ3ProductCatalogUpdated struct {
    Name        string `json:"name"`
    Description string `json:"description"`
}

type MbJ3PricingUpdated struct {
    CurrentPrice float64 `json:"currentPrice"`
}

type MbJ3OrderLine struct {
    ProductID   string  `json:"productId" chronicle:"key"`
    ProductName string  `json:"productName" chronicle:"join(MbJ3ProductCatalogUpdated,from=name)"`
    Description string  `json:"description" chronicle:"join(MbJ3ProductCatalogUpdated,from=description)"`
    UnitPrice   float64 `json:"unitPrice" chronicle:"join(MbJ3PricingUpdated,from=currentPrice)"`
}

type MbJ3Order struct {
    OrderID string          `json:"orderId" chronicle:"key"`
    Lines   []MbJ3OrderLine `json:"lines" chronicle:"children(MbJ3LineItemAdded,key=productId,identified-by=productId)"`
}

func registerMbJ3Order(registry *chronicle.Registry) (readmodels.Model[MbJ3Order], error) {
    _, err := chronicle.RegisterEvent[MbJ3LineItemAdded](registry, events.WithID("mb-j3-line-item-added"))
    if err != nil {
        return readmodels.Model[MbJ3Order]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ3ProductCatalogUpdated](registry, events.WithID("mb-j3-product-catalog-updated"))
    if err != nil {
        return readmodels.Model[MbJ3Order]{}, err
    }
    _, err = chronicle.RegisterEvent[MbJ3PricingUpdated](registry, events.WithID("mb-j3-pricing-updated"))
    if err != nil {
        return readmodels.Model[MbJ3Order]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbJ3Order](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

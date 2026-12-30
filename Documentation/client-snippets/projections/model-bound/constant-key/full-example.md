```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCK3ProductPurchased struct {
    ProductID string  `json:"productId"`
    Amount    float64 `json:"amount"`
}

type MbCK3ProductReturned struct {
    ProductID string  `json:"productId"`
    Amount    float64 `json:"amount"`
}

type MbCK3PageViewed struct {
    PageURL string `json:"pageUrl"`
}

type MbCK3StoreMetrics struct {
    ID              string `json:"id" chronicle:"key"`
    TotalPurchases  int32  `json:"totalPurchases" chronicle:"count(MbCK3ProductPurchased,key=value(\"store\"))"`
    TotalReturns    int32  `json:"totalReturns" chronicle:"count(MbCK3ProductReturned,key=value(\"store\"))"`
    NetTransactions int32  `json:"netTransactions" chronicle:"increment(MbCK3ProductPurchased,key=value(\"store\"));decrement(MbCK3ProductReturned,key=value(\"store\"))"`
    TotalPageViews  int32  `json:"totalPageViews" chronicle:"count(MbCK3PageViewed,key=value(\"store\"))"`
}

func registerMbCK3StoreMetrics(registry *chronicle.Registry) (readmodels.Model[MbCK3StoreMetrics], error) {
    _, err := chronicle.RegisterEvent[MbCK3ProductPurchased](registry, events.WithID("mb-c-k3-product-purchased"))
    if err != nil {
        return readmodels.Model[MbCK3StoreMetrics]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCK3ProductReturned](registry, events.WithID("mb-c-k3-product-returned"))
    if err != nil {
        return readmodels.Model[MbCK3StoreMetrics]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCK3PageViewed](registry, events.WithID("mb-c-k3-page-viewed"))
    if err != nil {
        return readmodels.Model[MbCK3StoreMetrics]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCK3StoreMetrics](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

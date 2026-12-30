```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChNoAutoLineItemAdded struct {
    ItemID      string  `json:"itemId"`
    ProductName string  `json:"productName"`
    Quantity    int32   `json:"quantity"`
    Price       float64 `json:"price"`
}

type MbChNoAutoLineItem struct {
    ID          string  `json:"id" chronicle:"key"`
    ProductName string  `json:"productName" chronicle:"no-auto;set(MbChNoAutoLineItemAdded,from=productName)"`
    Quantity    int32   `json:"quantity" chronicle:"no-auto;set(MbChNoAutoLineItemAdded,from=quantity)"`
    Price       float64 `json:"price" chronicle:"no-auto;set(MbChNoAutoLineItemAdded,from=price)"`
}

type MbChNoAutoOrder struct {
    ID    string               `json:"id" chronicle:"key"`
    Items []MbChNoAutoLineItem `json:"items" chronicle:"children(MbChNoAutoLineItemAdded,key=itemId,identified-by=id)"`
}

func registerMbChNoAutoOrder(registry *chronicle.Registry) (readmodels.Model[MbChNoAutoOrder], error) {
    _, err := chronicle.RegisterEvent[MbChNoAutoLineItemAdded](registry, events.WithID("mb-ch-no-auto-line-item-added"))
    if err != nil {
        return readmodels.Model[MbChNoAutoOrder]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChNoAutoOrder](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.WithNodes(projections.Node[MbChNoAutoLineItem](projections.NoAutoMap()))))
}
```

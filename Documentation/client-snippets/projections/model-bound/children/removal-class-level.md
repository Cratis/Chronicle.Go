```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChRemClassLineItemAdded struct {
    ItemID      string `json:"itemId"`
    Description string `json:"description"`
}

type MbChRemClassLineItemRemoved struct {
    OrderID string `json:"orderId"`
    ItemID  string `json:"itemId"`
}

type MbChRemClassOrderLine struct {
    ID          string `json:"id" chronicle:"key"`
    Description string `json:"description"`
}

type MbChRemClassOrder struct {
    ID    string                  `json:"id" chronicle:"key"`
    Lines []MbChRemClassOrderLine `json:"lines" chronicle:"children(MbChRemClassLineItemAdded,key=itemId,identified-by=id)"`
}

func registerMbChRemClassOrder(registry *chronicle.Registry) (readmodels.Model[MbChRemClassOrder], error) {
    _, err := chronicle.RegisterEvent[MbChRemClassLineItemAdded](registry, events.WithID("mb-ch-rem-class-line-item-added"))
    if err != nil {
        return readmodels.Model[MbChRemClassOrder]{}, err
    }
    lineItemRemoved, err := chronicle.RegisterEvent[MbChRemClassLineItemRemoved](registry, events.WithID("mb-ch-rem-class-line-item-removed"))
    if err != nil {
        return readmodels.Model[MbChRemClassOrder]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChRemClassOrder](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.WithNodes(projections.Node[MbChRemClassOrderLine](
            projections.RemovedWith(lineItemRemoved,
                projections.UsingKey(projections.Path[MbChRemClassLineItemRemoved, string]("itemId")),
                projections.UsingParentKey(projections.Path[MbChRemClassLineItemRemoved, string]("orderId")))))))
}
```

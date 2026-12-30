```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChRemPropLineItemAdded struct {
    ItemID      string `json:"itemId"`
    Description string `json:"description"`
}

type MbChRemPropLineItemRemoved struct {
    ItemID string `json:"itemId"`
}

type MbChRemPropOrderLine struct {
    ID          string `json:"id" chronicle:"key"`
    Description string `json:"description"`
}

type MbChRemPropOrder struct {
    ID    string                 `json:"id" chronicle:"key"`
    Lines []MbChRemPropOrderLine `json:"lines" chronicle:"children(MbChRemPropLineItemAdded,key=itemId,identified-by=id);remove(MbChRemPropLineItemRemoved,key=itemId)"`
}

func registerMbChRemPropOrder(registry *chronicle.Registry) (readmodels.Model[MbChRemPropOrder], error) {
    _, err := chronicle.RegisterEvent[MbChRemPropLineItemAdded](registry, events.WithID("mb-ch-rem-prop-line-item-added"))
    if err != nil {
        return readmodels.Model[MbChRemPropOrder]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChRemPropLineItemRemoved](registry, events.WithID("mb-ch-rem-prop-line-item-removed"))
    if err != nil {
        return readmodels.Model[MbChRemPropOrder]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChRemPropOrder](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

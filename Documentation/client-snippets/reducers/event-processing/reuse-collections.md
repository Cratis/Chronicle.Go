```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
    "slices"
)

type Ep8Item struct {
    ItemID string `json:"itemId"`
    Name   string `json:"name"`
}

type Ep8ReuseItemAdded struct {
    ItemID string `json:"itemId"`
    Name   string `json:"name"`
}

type Ep8ItemList struct {
    ID    string    `json:"id" chronicle:"key"`
    Items []Ep8Item `json:"items"`
}

func registerEp8ItemListReducer(registry *chronicle.Registry) (readmodels.Model[Ep8ItemList], error) {
    if _, err := chronicle.RegisterEvent[Ep8ReuseItemAdded](registry, events.WithID("ep8-reuse-item-added")); err != nil {
        return readmodels.Model[Ep8ItemList]{}, err
    }
    m, err := chronicle.RegisterReadModel[Ep8ItemList](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep8-item-list", []reducers.Handler{
        reducers.On(func(_ context.Context, event Ep8ReuseItemAdded, cur *Ep8ItemList, ec events.Context) (*Ep8ItemList, error) {
            next := Ep8ItemList{ID: string(ec.SourceID)}
            if cur != nil {
                // Copy rather than mutate cur.Items: a held snapshot may still reference it.
                next.Items = slices.Clone(cur.Items)
            }
            next.Items = append(next.Items, Ep8Item{ItemID: event.ItemID, Name: event.Name})
            return &next, nil
        }),
    })
    return m, err
}
```

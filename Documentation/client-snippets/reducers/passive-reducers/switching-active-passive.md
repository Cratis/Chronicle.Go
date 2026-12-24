```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type PrCSwitchableChanged struct {
    Value int32 `json:"value"`
}

type PrCSwitchableReadModel struct {
    ID    string `json:"id" chronicle:"key"`
    Value int32  `json:"value"`
}

type prCSwitchableReadModelReducer struct{}

func (prCSwitchableReadModelReducer) Apply(event PrCSwitchableChanged, current *PrCSwitchableReadModel, ec events.Context) *PrCSwitchableReadModel {
    next := PrCSwitchableReadModel{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Value = event.Value
    return &next
}

func registerPrCSwitchableReadModel(registry *chronicle.Registry) (readmodels.Model[PrCSwitchableReadModel], error) {
    if _, err := chronicle.RegisterEvent[PrCSwitchableChanged](registry, events.WithID("pr-c-switchable-changed")); err != nil {
        return readmodels.Model[PrCSwitchableReadModel]{}, err
    }
    model, err := chronicle.RegisterReadModel[PrCSwitchableReadModel](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[prCSwitchableReadModelReducer](registry, model, func() prCSwitchableReadModelReducer { return prCSwitchableReadModelReducer{} },
        reducers.WithID("switchable"),
        // Was active, now passive: it stops materializing but can still be read on demand.
        reducers.WithActive(false))
}
```

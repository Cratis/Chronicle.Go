```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type PrTempRecorded struct {
    Amount float64 `json:"amount"`
}

type PrTempModel struct {
    ID    string  `json:"id" chronicle:"key"`
    Total float64 `json:"total"`
}

type PrTempReducer struct{}

func (PrTempReducer) Recorded(event PrTempRecorded, current *PrTempModel, ec events.Context) *PrTempModel {
    next := PrTempModel{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Total += event.Amount
    return &next
}

func registerPrTemp(registry *chronicle.Registry) (readmodels.Model[PrTempModel], error) {
    if _, err := chronicle.RegisterEvent[PrTempRecorded](registry, events.WithID("pr-temp-recorded")); err != nil {
        return readmodels.Model[PrTempModel]{}, err
    }
    model, err := chronicle.RegisterReadModel[PrTempModel](registry, readmodels.Passive())
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[PrTempReducer](registry, model, func() PrTempReducer { return PrTempReducer{} })
}
```

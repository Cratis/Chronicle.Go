```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type TgRd4Happened struct {
    Data string `json:"data"`
}

type TgRd4Summary struct {
    ID    string `json:"id" chronicle:"key"`
    Count int32  `json:"count"`
}

func registerTgRd4Reducer(registry *chronicle.Registry) (readmodels.Model[TgRd4Summary], error) {
    if _, err := chronicle.RegisterEvent[TgRd4Happened](registry, events.WithID("tg-rd4-happened")); err != nil {
        return readmodels.Model[TgRd4Summary]{}, err
    }
    m, err := chronicle.RegisterReadModel[TgRd4Summary](registry)
    if err != nil {
        return m, err
    }
    // Tags only label the reducer; they never filter which events it receives.
    err = chronicle.RegisterReducerHandlers(registry, m, "tg-rd4", []reducers.Handler{
        reducers.On(func(_ context.Context, _ TgRd4Happened, current *TgRd4Summary, ec events.Context) (*TgRd4Summary, error) {
            next := TgRd4Summary{ID: string(ec.SourceID)}
            if current != nil {
                next = *current
            }
            next.Count++
            return &next, nil
        }),
    }, reducers.WithTags("Analytics", "Reporting", "Executive"))
    return m, err
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type TgRd3Happened struct {
    Data string `json:"data"`
}

type TgRd3Summary struct {
    ID    string `json:"id" chronicle:"key"`
    Count int32  `json:"count"`
}

func registerTgRd3Reducer(registry *chronicle.Registry) (readmodels.Model[TgRd3Summary], error) {
    if _, err := chronicle.RegisterEvent[TgRd3Happened](registry, events.WithID("tg-rd3-happened")); err != nil {
        return readmodels.Model[TgRd3Summary]{}, err
    }
    m, err := chronicle.RegisterReadModel[TgRd3Summary](registry)
    if err != nil {
        return m, err
    }
    // Tags only label the reducer; they never filter which events it receives.
    err = chronicle.RegisterReducerHandlers(registry, m, "tg-rd3", []reducers.Handler{
        reducers.On(func(_ context.Context, _ TgRd3Happened, current *TgRd3Summary, ec events.Context) (*TgRd3Summary, error) {
            next := TgRd3Summary{ID: string(ec.SourceID)}
            if current != nil {
                next = *current
            }
            next.Count++
            return &next, nil
        }),
    }, reducers.WithTags("Analytics", "Compliance", "Auditing"))
    return m, err
}
```

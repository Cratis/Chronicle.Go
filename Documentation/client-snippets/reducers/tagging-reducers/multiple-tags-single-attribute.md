```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type TgRd2Happened struct {
    Data string `json:"data"`
}

type TgRd2Summary struct {
    ID    string `json:"id" chronicle:"key"`
    Count int32  `json:"count"`
}

func registerTgRd2Reducer(registry *chronicle.Registry) (readmodels.Model[TgRd2Summary], error) {
    if _, err := chronicle.RegisterEvent[TgRd2Happened](registry, events.WithID("tg-rd2-happened")); err != nil {
        return readmodels.Model[TgRd2Summary]{}, err
    }
    m, err := chronicle.RegisterReadModel[TgRd2Summary](registry)
    if err != nil {
        return m, err
    }
    // Tags only label the reducer; they never filter which events it receives.
    err = chronicle.RegisterReducerHandlers(registry, m, "tg-rd2", []reducers.Handler{
        reducers.On(func(_ context.Context, _ TgRd2Happened, current *TgRd2Summary, ec events.Context) (*TgRd2Summary, error) {
            next := TgRd2Summary{ID: string(ec.SourceID)}
            if current != nil {
                next = *current
            }
            next.Count++
            return &next, nil
        }),
    }, reducers.WithTags("Analytics", "Reporting", "Dashboard"))
    return m, err
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type TgRd1Happened struct {
    Data string `json:"data"`
}

type TgRd1Summary struct {
    ID    string `json:"id" chronicle:"key"`
    Count int32  `json:"count"`
}

func registerTgRd1Reducer(registry *chronicle.Registry) (readmodels.Model[TgRd1Summary], error) {
    if _, err := chronicle.RegisterEvent[TgRd1Happened](registry, events.WithID("tg-rd1-happened")); err != nil {
        return readmodels.Model[TgRd1Summary]{}, err
    }
    m, err := chronicle.RegisterReadModel[TgRd1Summary](registry)
    if err != nil {
        return m, err
    }
    // Tags only label the reducer; they never filter which events it receives.
    err = chronicle.RegisterReducerHandlers(registry, m, "tg-rd1", []reducers.Handler{
        reducers.On(func(_ context.Context, _ TgRd1Happened, current *TgRd1Summary, ec events.Context) (*TgRd1Summary, error) {
            next := TgRd1Summary{ID: string(ec.SourceID)}
            if current != nil {
                next = *current
            }
            next.Count++
            return &next, nil
        }),
    }, reducers.WithTags("Analytics"))
    return m, err
}
```

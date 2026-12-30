```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type ExBUserInvited struct {
    UserID string `json:"userId"`
}

type ExBUserTotals struct {
    ID    string `json:"id" chronicle:"key"`
    Count int32  `json:"count"`
}

type exBUserTotalsReducer struct{}

func (exBUserTotalsReducer) UserInvited(_ ExBUserInvited, cur *ExBUserTotals, ec events.Context) *ExBUserTotals {
    next := ExBUserTotals{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Count++
    return &next
}

func registerExBUserTotals(registry *chronicle.Registry) (readmodels.Model[ExBUserTotals], error) {
    if _, err := chronicle.RegisterEvent[ExBUserInvited](registry, events.WithID("ex-b-user-invited")); err != nil {
        return readmodels.Model[ExBUserTotals]{}, err
    }
    model, err := chronicle.RegisterReadModel[ExBUserTotals](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[exBUserTotalsReducer](registry, model, func() exBUserTotalsReducer { return exBUserTotalsReducer{} },
        reducers.WithID("user-totals"),
        reducers.WithSourceStore("identity-service"))
}
```

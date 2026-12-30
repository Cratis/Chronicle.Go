```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbRm1AccountOpened struct {
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

type MbRm1AccountClosed struct{}

type MbRm1Account struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name" chronicle:"set(MbRm1AccountOpened,from=name)"`
    Balance float64 `json:"balance" chronicle:"set(MbRm1AccountOpened,from=balance)"`
}

func registerMbRm1Account(registry *chronicle.Registry) (readmodels.Model[MbRm1Account], error) {
    accountOpened, err := chronicle.RegisterEvent[MbRm1AccountOpened](registry, events.WithID("mb-rm1-account-opened"))
    if err != nil {
        return readmodels.Model[MbRm1Account]{}, err
    }
    accountClosed, err := chronicle.RegisterEvent[MbRm1AccountClosed](registry, events.WithID("mb-rm1-account-closed"))
    if err != nil {
        return readmodels.Model[MbRm1Account]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbRm1Account](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(accountOpened),
        projections.RemovedWith(accountClosed)))
}
```

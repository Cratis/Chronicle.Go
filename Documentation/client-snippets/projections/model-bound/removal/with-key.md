```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbRm3AccountOpened struct {
    Name string `json:"name"`
}

type MbRm3AccountClosed struct {
    AccountID string `json:"accountId"`
}

type MbRm3Account struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name" chronicle:"set(MbRm3AccountOpened,from=name)"`
}

func registerMbRm3Account(registry *chronicle.Registry) (readmodels.Model[MbRm3Account], error) {
    accountOpened, err := chronicle.RegisterEvent[MbRm3AccountOpened](registry, events.WithID("mb-rm3-account-opened"))
    if err != nil {
        return readmodels.Model[MbRm3Account]{}, err
    }
    accountClosed, err := chronicle.RegisterEvent[MbRm3AccountClosed](registry, events.WithID("mb-rm3-account-closed"))
    if err != nil {
        return readmodels.Model[MbRm3Account]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbRm3Account](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(accountOpened),
        projections.RemovedWith(accountClosed, projections.UsingKey(projections.Path[MbRm3AccountClosed, string]("accountId")))))
}
```

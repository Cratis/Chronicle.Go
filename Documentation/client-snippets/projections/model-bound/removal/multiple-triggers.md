```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbRm2AccountOpened struct {
    Name string `json:"name"`
}

type MbRm2AccountClosed struct{}

type MbRm2AccountMerged struct {
    SourceAccountID string `json:"sourceAccountId"`
}

type MbRm2Account struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name" chronicle:"set(MbRm2AccountOpened,from=name)"`
}

func registerMbRm2Account(registry *chronicle.Registry) (readmodels.Model[MbRm2Account], error) {
    accountOpened, err := chronicle.RegisterEvent[MbRm2AccountOpened](registry, events.WithID("mb-rm2-account-opened"))
    if err != nil {
        return readmodels.Model[MbRm2Account]{}, err
    }
    accountClosed, err := chronicle.RegisterEvent[MbRm2AccountClosed](registry, events.WithID("mb-rm2-account-closed"))
    if err != nil {
        return readmodels.Model[MbRm2Account]{}, err
    }
    accountMerged, err := chronicle.RegisterEvent[MbRm2AccountMerged](registry, events.WithID("mb-rm2-account-merged"))
    if err != nil {
        return readmodels.Model[MbRm2Account]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbRm2Account](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(accountOpened),
        projections.RemovedWith(accountClosed),
        projections.RemovedWith(accountMerged, projections.UsingKey(projections.Path[MbRm2AccountMerged, string]("sourceAccountId")))))
}
```

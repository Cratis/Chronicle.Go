```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbIdxBasicAccountOpened struct {
    Name           string  `json:"name"`
    InitialBalance float64 `json:"initialBalance"`
}

type MbIdxBasicAccountInfo struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Balance float64 `json:"balance" chronicle:"set(MbIdxBasicAccountOpened,from=initialBalance)"`
}

func registerMbIdxBasicAccountInfo(registry *chronicle.Registry) (readmodels.Model[MbIdxBasicAccountInfo], error) {
    accountOpened, err := chronicle.RegisterEvent[MbIdxBasicAccountOpened](registry, events.WithID("mb-idx-basic-account-opened"))
    if err != nil {
        return readmodels.Model[MbIdxBasicAccountInfo]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbIdxBasicAccountInfo](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(accountOpened)))
}
```

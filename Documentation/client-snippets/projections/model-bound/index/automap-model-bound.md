```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbIdxAutoAccountOpened struct {
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

type MbIdxAutoMbAccountInfo struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

func registerMbIdxAutoMbAccountInfo(registry *chronicle.Registry) (readmodels.Model[MbIdxAutoMbAccountInfo], error) {
    accountOpened, err := chronicle.RegisterEvent[MbIdxAutoAccountOpened](registry, events.WithID("mb-idx-auto-account-opened"))
    if err != nil {
        return readmodels.Model[MbIdxAutoMbAccountInfo]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbIdxAutoMbAccountInfo](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(accountOpened)))
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbIdxExpAccountOpened struct {
    Name           string  `json:"name"`
    InitialBalance float64 `json:"initialBalance"`
}

type MbIdxExpMbAccountInfo struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name" chronicle:"set(MbIdxExpAccountOpened,from=name)"`
    Balance float64 `json:"balance" chronicle:"set(MbIdxExpAccountOpened,from=initialBalance)"`
}

func registerMbIdxExpMbAccountInfo(registry *chronicle.Registry) (readmodels.Model[MbIdxExpMbAccountInfo], error) {
    _, err := chronicle.RegisterEvent[MbIdxExpAccountOpened](registry, events.WithID("mb-idx-exp-account-opened"))
    if err != nil {
        return readmodels.Model[MbIdxExpMbAccountInfo]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbIdxExpMbAccountInfo](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

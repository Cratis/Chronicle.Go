```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
    "slices"
)

type Ep7InvalidDataDetected struct {
    Reason string `json:"reason"`
}

type Ep7ValidationResult struct {
    ID      string   `json:"id" chronicle:"key"`
    IsValid bool     `json:"isValid"`
    Errors  []string `json:"errors"`
}

func registerEp7ValidationResultReducer(registry *chronicle.Registry) (readmodels.Model[Ep7ValidationResult], error) {
    if _, err := chronicle.RegisterEvent[Ep7InvalidDataDetected](registry, events.WithID("ep7-invalid-data-detected")); err != nil {
        return readmodels.Model[Ep7ValidationResult]{}, err
    }
    m, err := chronicle.RegisterReadModel[Ep7ValidationResult](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep7-validation-result", []reducers.Handler{
        reducers.On(func(_ context.Context, event Ep7InvalidDataDetected, cur *Ep7ValidationResult, ec events.Context) (*Ep7ValidationResult, error) {
            next := Ep7ValidationResult{ID: string(ec.SourceID)}
            if cur != nil {
                next.Errors = slices.Clone(cur.Errors)
            }
            next.IsValid = false
            next.Errors = append(next.Errors, event.Reason)
            return &next, nil
        }),
    })
    return m, err
}
```

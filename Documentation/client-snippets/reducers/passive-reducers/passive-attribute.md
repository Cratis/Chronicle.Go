```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type PrDTransactionCompleted struct {
    Amount float64 `json:"amount"`
}

type PrDAdHocReport struct {
    ID               string    `json:"id" chronicle:"key"`
    TotalRevenue     float64   `json:"totalRevenue"`
    TransactionCount int32     `json:"transactionCount"`
    GeneratedAt      time.Time `json:"generatedAt"`
}

type prDAdHocReportReducer struct{}

func (prDAdHocReportReducer) Apply(event PrDTransactionCompleted, current *PrDAdHocReport, ec events.Context) *PrDAdHocReport {
    next := PrDAdHocReport{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.TotalRevenue += event.Amount
    next.TransactionCount++
    next.GeneratedAt = ec.Occurred
    return &next
}

func registerPrDAdHocReport(registry *chronicle.Registry) (readmodels.Model[PrDAdHocReport], error) {
    if _, err := chronicle.RegisterEvent[PrDTransactionCompleted](registry, events.WithID("pr-d-transaction-completed")); err != nil {
        return readmodels.Model[PrDAdHocReport]{}, err
    }
    model, err := chronicle.RegisterReadModel[PrDAdHocReport](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[prDAdHocReportReducer](registry, model, func() prDAdHocReportReducer { return prDAdHocReportReducer{} },
        reducers.WithID("ad-hoc-report"),
        reducers.Passive())
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
    "maps"
)

type PrEPaymentReceived struct {
    Category string  `json:"category"`
    Amount   float64 `json:"amount"`
}

type PrEMonthlyRevenueReport struct {
    ID                string             `json:"id" chronicle:"key"`
    TotalRevenue      float64            `json:"totalRevenue"`
    RevenueByCategory map[string]float64 `json:"revenueByCategory"`
}

type prEMonthlyRevenueReportReducer struct{}

func (prEMonthlyRevenueReportReducer) Apply(event PrEPaymentReceived, current *PrEMonthlyRevenueReport, ec events.Context) *PrEMonthlyRevenueReport {
    next := PrEMonthlyRevenueReport{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.RevenueByCategory = maps.Clone(next.RevenueByCategory)
    if next.RevenueByCategory == nil {
        next.RevenueByCategory = map[string]float64{}
    }
    next.TotalRevenue += event.Amount
    next.RevenueByCategory[event.Category] += event.Amount
    return &next
}

func registerPrEMonthlyRevenueReport(registry *chronicle.Registry) (readmodels.Model[PrEMonthlyRevenueReport], error) {
    if _, err := chronicle.RegisterEvent[PrEPaymentReceived](registry, events.WithID("pr-e-payment-received")); err != nil {
        return readmodels.Model[PrEMonthlyRevenueReport]{}, err
    }
    model, err := chronicle.RegisterReadModel[PrEMonthlyRevenueReport](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[prEMonthlyRevenueReportReducer](registry, model, func() prEMonthlyRevenueReportReducer { return prEMonthlyRevenueReportReducer{} },
        reducers.WithID("monthly-revenue-report"),
        reducers.Passive())
}
```

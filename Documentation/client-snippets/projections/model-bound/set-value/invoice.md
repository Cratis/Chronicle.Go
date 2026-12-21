```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbSv1InvoiceIssued struct {
    Amount float64 `json:"amount"`
}

type MbSv1InvoicePaid struct{}

type MbSv1Invoice struct {
    ID     string  `json:"id" chronicle:"key"`
    Amount float64 `json:"amount" chronicle:"set(MbSv1InvoiceIssued,from=amount)"`
    Status string  `json:"status" chronicle:"value(MbSv1InvoiceIssued,value=\"issued\");value(MbSv1InvoicePaid,value=\"paid\")"`
}

func registerMbSv1Invoice(registry *chronicle.Registry) (readmodels.Model[MbSv1Invoice], error) {
    _, err := chronicle.RegisterEvent[MbSv1InvoiceIssued](registry, events.WithID("mb-sv1-invoice-issued"))
    if err != nil {
        return readmodels.Model[MbSv1Invoice]{}, err
    }
    _, err = chronicle.RegisterEvent[MbSv1InvoicePaid](registry, events.WithID("mb-sv1-invoice-paid"))
    if err != nil {
        return readmodels.Model[MbSv1Invoice]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbSv1Invoice](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

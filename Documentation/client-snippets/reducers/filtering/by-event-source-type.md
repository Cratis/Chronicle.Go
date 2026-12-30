```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type FlAInvoiceIssued struct {
    Amount float64 `json:"amount"`
}

type FlACustomerInvoiceTotal struct {
    ID     string  `json:"id" chronicle:"key"`
    Amount float64 `json:"amount"`
}

type flACustomerInvoiceTotalReducer struct{}

func (flACustomerInvoiceTotalReducer) InvoiceIssued(event FlAInvoiceIssued, cur *FlACustomerInvoiceTotal, ec events.Context) *FlACustomerInvoiceTotal {
    next := FlACustomerInvoiceTotal{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Amount += event.Amount
    return &next
}

func registerFlACustomerInvoiceTotal(registry *chronicle.Registry) (readmodels.Model[FlACustomerInvoiceTotal], error) {
    if _, err := chronicle.RegisterEvent[FlAInvoiceIssued](registry, events.WithID("fl-a-invoice-issued")); err != nil {
        return readmodels.Model[FlACustomerInvoiceTotal]{}, err
    }
    model, err := chronicle.RegisterReadModel[FlACustomerInvoiceTotal](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[flACustomerInvoiceTotalReducer](registry, model, func() flACustomerInvoiceTotalReducer { return flACustomerInvoiceTotalReducer{} },
        reducers.WithEventSourceType("customer"))
}
```

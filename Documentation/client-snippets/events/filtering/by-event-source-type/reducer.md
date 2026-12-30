```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EfRsInvoiceIssued struct {
    Amount float64 `json:"amount"`
}

type EfRsCustomerInvoiceTotal struct {
    ID     string  `json:"id" chronicle:"key"`
    Amount float64 `json:"amount"`
}

type efRsCustomerInvoiceTotalReducer struct{}

func (efRsCustomerInvoiceTotalReducer) InvoiceIssued(event EfRsInvoiceIssued, cur *EfRsCustomerInvoiceTotal, ec events.Context) *EfRsCustomerInvoiceTotal {
    next := EfRsCustomerInvoiceTotal{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Amount += event.Amount
    return &next
}

func registerEfRsCustomerInvoiceTotal(registry *chronicle.Registry) (readmodels.Model[EfRsCustomerInvoiceTotal], error) {
    if _, err := chronicle.RegisterEvent[EfRsInvoiceIssued](registry, events.WithID("ef-rs-invoice-issued")); err != nil {
        return readmodels.Model[EfRsCustomerInvoiceTotal]{}, err
    }
    model, err := chronicle.RegisterReadModel[EfRsCustomerInvoiceTotal](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[efRsCustomerInvoiceTotalReducer](registry, model, func() efRsCustomerInvoiceTotalReducer { return efRsCustomerInvoiceTotalReducer{} },
        reducers.WithEventSourceType("customer"))
}
```

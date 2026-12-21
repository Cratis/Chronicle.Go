```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type FluentReactorInvoiceIssued struct {
    Customer string  `json:"customer"`
    Amount   float64 `json:"amount"`
}

type FluentReactorInvoicePaid struct {
    Amount float64 `json:"amount"`
}

type InvoiceNotifications interface {
    Issued(customer string, amount float64)
    Paid(amount float64)
}

func registerInvoiceNotifications(registry *chronicle.Registry, notifications InvoiceNotifications) error {
    if _, err := chronicle.RegisterEvent[FluentReactorInvoiceIssued](registry, events.WithID("fluent-reactor-invoice-issued")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[FluentReactorInvoicePaid](registry, events.WithID("fluent-reactor-invoice-paid")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "invoice-notifications", []reactors.Handler{
        reactors.On(func(ctx context.Context, event FluentReactorInvoiceIssued) error {
            notifications.Issued(event.Customer, event.Amount)
            return nil
        }),
        reactors.On(func(ctx context.Context, event FluentReactorInvoicePaid) error {
            notifications.Paid(event.Amount)
            return nil
        }),
    })
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "fmt"
)

type FluentReactorStartupInvoiceIssued struct {
    Customer string  `json:"customer"`
    Amount   float64 `json:"amount"`
}

func registerInvoiceLog(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[FluentReactorStartupInvoiceIssued](registry, events.WithID("fluent-reactor-startup-invoice-issued")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandler(registry, "invoice-log",
        func(ctx context.Context, event FluentReactorStartupInvoiceIssued) error {
            fmt.Println("Invoice issued to", event.Customer)
            return nil
        })
}
```

```go
import (
    "github.com/cratis/chronicle.go/captures"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CapturesIndexInvoiceStatusChanged struct {
    Status string `json:"status"`
}

func defineInvoiceCapture(registry *chronicle.Registry) (captures.Definition, error) {
    statusChanged, err := chronicle.RegisterEvent[CapturesIndexInvoiceStatusChanged](registry, events.WithID("InvoiceStatusChanged"))
    if err != nil {
        return captures.Definition{}, err
    }
    return new(captures.Builder).
        From(captures.API("InvoicingApi", "/invoices", "10m")).
        Key("id").
        Append(captures.Append(statusChanged, captures.PropertyChanges("status"), map[string]string{"Status": "$.status"})).
        Build("InvoiceCapture")
}
```

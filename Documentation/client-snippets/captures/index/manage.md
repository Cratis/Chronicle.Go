```go
import (
    "github.com/cratis/chronicle.go/captures"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CapturesIndexManageInvoiceStatusChanged struct {
    Status string `json:"status"`
}

func validateAndSave(ctx context.Context, store *chronicle.EventStore, registry *chronicle.Registry) error {
    statusChanged, err := chronicle.RegisterEvent[CapturesIndexManageInvoiceStatusChanged](registry, events.WithID("InvoiceStatusChanged"))
    if err != nil {
        return err
    }
    definition, err := new(captures.Builder).
        From(captures.API("InvoicingApi", "/invoices", "10m")).
        Key("id").
        Append(captures.Append(statusChanged, captures.PropertyChanges("status"), map[string]string{"Status": "$.status"})).
        Build("InvoiceCapture")
    if err != nil {
        return err
    }
    // Validate against the kernel first; a ValidationError reports each message.
    if err := store.Captures().Validate(ctx, definition); err != nil {
        return err
    }
    // Save stores the definition under its stable id without activating it.
    return store.Captures().Save(ctx, definition)
}
```

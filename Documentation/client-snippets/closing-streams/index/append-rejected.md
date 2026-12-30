```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/constraints"
    "fmt"
)

type ClosingStreamsInvoiceLineAdded struct {
    Description string  `json:"description"`
    Amount      float64 `json:"amount"`
}

func tryAppendLine(ctx context.Context, store *chronicle.EventStore, invoiceID events.SourceID) (bool, error) {
    result, err := store.EventLog().AppendWithMetadata(ctx, invoiceID, ClosingStreamsInvoiceLineAdded{Description: "Consulting", Amount: 500},
        eventsequences.WithRoute(eventsequences.Route{StreamType: "invoices", StreamID: "invoice-42"}))
    if err != nil {
        return false, err
    }
    for _, violation := range result.Result().ConstraintViolations {
        if violation.Type == constraints.StreamClosed {
            fmt.Println("The invoice is closed:", violation.Message)
            return false, nil
        }
    }
    return true, nil
}
```

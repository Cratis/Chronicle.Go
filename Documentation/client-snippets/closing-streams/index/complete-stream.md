```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "fmt"
)

func closeInvoiceStream(ctx context.Context, store *chronicle.EventStore, invoiceStreamID events.StreamID) error {
    position, err := store.EventLog().CompleteStream(ctx, "invoices", invoiceStreamID)
    if err != nil {
        return fmt.Errorf("failed to close stream: %w", err)
    }
    fmt.Printf("Stream closed at sequence number %d\n", position)
    return nil
}
```

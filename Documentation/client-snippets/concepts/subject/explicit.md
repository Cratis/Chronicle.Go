```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type SubjectShippingAddressChanged struct {
    Street string `json:"street"`
}

func changeAddress(ctx context.Context, store *chronicle.EventStore, orderID events.SourceID, customerID events.Subject, street string) error {
    // The order owns the event source; the customer owns the personal data.
    _, err := store.EventLog().AppendWithMetadata(ctx, orderID, SubjectShippingAddressChanged{Street: street},
        eventsequences.WithSubject(customerID))
    return err
}
```

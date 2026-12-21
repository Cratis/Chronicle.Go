```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SubjectShippingAddressChangedWithImplicitSubject struct {
    Order    string `json:"order"`
    Customer string `json:"customer" chronicle:"subject"`
    Street   string `json:"street" chronicle:"pii"`
    City     string `json:"city" chronicle:"pii"`
}

func registerSubjectImplicit(registry *chronicle.Registry) error {
    // The subject is derived from the property marked chronicle:"subject".
    _, err := chronicle.RegisterEvent[SubjectShippingAddressChangedWithImplicitSubject](registry, events.WithID("subject-shipping-address-changed-with-implicit-subject"))
    return err
}

func changeImplicit(ctx context.Context, store *chronicle.EventStore, orderID events.SourceID, customer, street, city string) error {
    _, err := store.EventLog().Append(ctx, orderID, SubjectShippingAddressChangedWithImplicitSubject{Order: string(orderID), Customer: customer, Street: street, City: city})
    return err
}
```

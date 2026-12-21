```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

// A value cannot be both: this declaration is refused when the event is registered.
type EncryptedCustomerRegistered struct {
    SomeValue string `json:"someValue" chronicle:"pii;encrypted"`
}

func registerEncryptedCustomerRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[EncryptedCustomerRegistered](registry, events.WithID("encrypted-customer-registered"))
    return err // fails with chronicle.ErrInvalidConfiguration
}
```

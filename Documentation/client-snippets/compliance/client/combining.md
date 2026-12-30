```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type CombiningEmailAddress string

type CombiningPersonName string

type CombiningCustomerRegistered struct {
    Name             CombiningPersonName  `json:"name"`             // protected via its type
    Email            CombiningEmailAddress `json:"email"`           // protected via its type
    InternalNote     string                `json:"internalNote" chronicle:"pii"` // protected via the property
    CustomerCategory string                `json:"customerCategory"`
}

func registerCombiningCustomerRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[CombiningCustomerRegistered](registry, events.WithID("combining-customer-registered"),
        events.WithProtection(
            compliance.For[CombiningPersonName](compliance.Classification{PII: true}),
            compliance.For[CombiningEmailAddress](compliance.Classification{PII: true})))
    return err
}
```

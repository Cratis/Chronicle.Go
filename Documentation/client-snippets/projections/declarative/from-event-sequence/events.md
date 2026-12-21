```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecFromEventSequenceOrderCreated struct {
    OrderNumber string  `json:"orderNumber"`
    CustomerID  string  `json:"customerId"`
    TotalAmount float64 `json:"totalAmount"`
}

type DecFromEventSequenceOrderUpdated struct {
    OrderNumber    string  `json:"orderNumber"`
    NewTotalAmount float64 `json:"newTotalAmount"`
}

type DecFromEventSequenceOrderShipped struct {
    OrderNumber string    `json:"orderNumber"`
    ShippedAt   time.Time `json:"shippedAt"`
}

func registerDecFromEventSequenceEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[DecFromEventSequenceOrderCreated](registry, events.WithID("dec-from-event-sequence-order-created")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[DecFromEventSequenceOrderUpdated](registry, events.WithID("dec-from-event-sequence-order-updated")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[DecFromEventSequenceOrderShipped](registry, events.WithID("dec-from-event-sequence-order-shipped"))
    return err
}
```

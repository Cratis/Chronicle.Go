```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ModelingEventsOrderID string

type ModelingEventsMoney struct {
    Amount   float64 `json:"amount"`
    Currency string  `json:"currency"`
}

// Nullable smell: "sometimes there's a discount, sometimes not".
type ModelingEventsOrderPlacedWithNullableDiscount struct {
    ID       ModelingEventsOrderID `json:"id"`
    Total    ModelingEventsMoney   `json:"total"`
    Discount *ModelingEventsMoney  `json:"discount"`
}

// Two facts.
type ModelingEventsOrderPlaced struct {
    ID    ModelingEventsOrderID `json:"id"`
    Total ModelingEventsMoney   `json:"total"`
}

type ModelingEventsDiscountApplied struct {
    ID       ModelingEventsOrderID `json:"id"`
    Discount ModelingEventsMoney   `json:"discount"`
}

func registerModelingEventsOrder(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[ModelingEventsOrderPlaced](registry, events.WithID("modeling-events-order-placed")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[ModelingEventsDiscountApplied](registry, events.WithID("modeling-events-discount-applied"))
    return err
}
```

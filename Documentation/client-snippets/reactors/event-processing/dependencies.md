```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type EventProcessingOrderPlaced struct {
    Total float64 `json:"total"`
}

type ShippingService interface {
    Schedule(ctx context.Context, orderID string, price float64) error
}

type PricingService interface {
    PriceFor(total float64) float64
}

// Dependencies are ordinary fields: the factory passed to RegisterReactor builds the reactor with them.
type EventProcessingOrderProcessor struct {
    shipping ShippingService
    pricing  PricingService
}

func (p *EventProcessingOrderProcessor) Placed(ctx context.Context, event EventProcessingOrderPlaced, ec events.Context) error {
    return p.shipping.Schedule(ctx, string(ec.SourceID), p.pricing.PriceFor(event.Total))
}

func registerOrderProcessor(registry *chronicle.Registry, shipping ShippingService, pricing PricingService) error {
    if _, err := chronicle.RegisterEvent[EventProcessingOrderPlaced](registry, events.WithID("event-processing-order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*EventProcessingOrderProcessor](registry, func() *EventProcessingOrderProcessor {
        return &EventProcessingOrderProcessor{shipping: shipping, pricing: pricing}
    })
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrmDepOrderCreated struct {
    OrderID string `json:"orderId"`
}

type TrmDepOrderSummary struct {
    ID      string  `json:"id" chronicle:"key"`
    OrderID string  `json:"orderId"`
    Total   float64 `json:"total"`
}

type TrmDepPricingService interface {
    BasePrice() float64
}

type TrmDepReducer struct {
    pricing TrmDepPricingService
}

func (r TrmDepReducer) OrderCreated(event TrmDepOrderCreated, _ *TrmDepOrderSummary, ec events.Context) *TrmDepOrderSummary {
    return &TrmDepOrderSummary{ID: string(ec.SourceID), OrderID: event.OrderID, Total: r.pricing.BasePrice()}
}

type TrmDepFixedPricing struct{}

func (TrmDepFixedPricing) BasePrice() float64 { return 0 }

func TestTrmDep(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmDepOrderCreated](registry, events.WithID("trm-dep-order-created")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[TrmDepOrderSummary](registry)
    if err != nil {
        t.Fatal(err)
    }
    // The reducer's collaborators are plain constructor closures, exactly as in production.
    pricing := TrmDepFixedPricing{}
    if err := chronicle.RegisterReducer[TrmDepReducer](registry, model, func() TrmDepReducer { return TrmDepReducer{pricing: pricing} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReadModelScenario[TrmDepOrderSummary](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()

    if err := scenario.Given(ctx, "order-1", TrmDepOrderCreated{OrderID: "order-1"}); err != nil {
        t.Fatal(err)
    }
    instance, err := scenario.Instance(ctx)
    if err != nil || instance.Value.Total != 0 {
        t.Fatalf("unexpected instance %+v (%v)", instance.Value, err)
    }
}
```

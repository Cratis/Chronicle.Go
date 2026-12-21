```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrsDOrderShipped struct {
    OrderID string `json:"orderId"`
    Carrier string `json:"carrier"`
}

type TrsDShippingConfirmationRequested struct {
    OrderID string `json:"orderId"`
    Carrier string `json:"carrier"`
}

type TrsDReactor struct{}

func (*TrsDReactor) OrderShipped(event TrsDOrderShipped) TrsDShippingConfirmationRequested {
    return TrsDShippingConfirmationRequested{OrderID: event.OrderID, Carrier: event.Carrier}
}

func TestTrsD(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrsDOrderShipped](registry, events.WithID("trs-d-order-shipped")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrsDShippingConfirmationRequested](registry, events.WithID("trs-d-shipping-confirmation-requested")); err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReactor[*TrsDReactor](registry, func() *TrsDReactor { return &TrsDReactor{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReactorScenario[*TrsDReactor](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "order-1", TrsDOrderShipped{OrderID: "order-1", Carrier: "DHL"}); err != nil {
        t.Fatal(err)
    }
    chronicletest.ShouldHaveProduced[TrsDShippingConfirmationRequested](t, scenario.Produced(),
        func(confirmation TrsDShippingConfirmationRequested) bool { return confirmation.Carrier == "DHL" })
}
```

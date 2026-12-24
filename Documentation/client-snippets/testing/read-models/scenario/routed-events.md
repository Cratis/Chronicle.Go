```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrmRoutePaymentReceived struct {
    Amount float64 `json:"amount"`
}

type TrmRoutePaymentRoute struct {
    ID         string  `json:"id" chronicle:"key"`
    Amount     float64 `json:"amount"`
    SourceType string  `json:"sourceType"`
    StreamType string  `json:"streamType"`
    StreamID   string  `json:"streamId"`
}

type TrmRouteReducer struct{}

func (TrmRouteReducer) PaymentReceived(event TrmRoutePaymentReceived, _ *TrmRoutePaymentRoute, ec events.Context) *TrmRoutePaymentRoute {
    return &TrmRoutePaymentRoute{ID: string(ec.SourceID), Amount: event.Amount, SourceType: string(ec.SourceType), StreamType: string(ec.StreamType), StreamID: string(ec.StreamID)}
}

func TestTrmRoute(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmRoutePaymentReceived](registry, events.WithID("trm-route-payment-received")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[TrmRoutePaymentRoute](registry)
    if err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReducer[TrmRouteReducer](registry, model, func() TrmRouteReducer { return TrmRouteReducer{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReadModelScenario[TrmRoutePaymentRoute](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()

    if err := scenario.Given(ctx, "payment-1", TrmRoutePaymentReceived{Amount: 25}); err != nil {
        t.Fatal(err)
    }
    instance, err := scenario.Instance(ctx)
    if err != nil {
        t.Fatal(err)
    }
    if instance.Value.Amount != 25 {
        t.Fatalf("amount = %v", instance.Value.Amount)
    }
}
```

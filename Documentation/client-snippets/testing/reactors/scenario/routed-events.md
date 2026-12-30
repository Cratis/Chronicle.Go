```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrsCRoutedPaymentReceived struct {
    Amount float64 `json:"amount"`
}

type TrsCPaymentRouteObserved struct {
    Amount     float64 `json:"amount"`
    SourceType string  `json:"sourceType"`
    StreamType string  `json:"streamType"`
    StreamID   string  `json:"streamId"`
}

type TrsCReactor struct{}

func (*TrsCReactor) RoutedPaymentReceived(event TrsCRoutedPaymentReceived, ec events.Context) TrsCPaymentRouteObserved {
    return TrsCPaymentRouteObserved{Amount: event.Amount, SourceType: string(ec.SourceType), StreamType: string(ec.StreamType), StreamID: string(ec.StreamID)}
}

func TestTrsC(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrsCRoutedPaymentReceived](registry, events.WithID("trs-c-routed-payment-received")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrsCPaymentRouteObserved](registry, events.WithID("trs-c-payment-route-observed")); err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReactor[*TrsCReactor](registry, func() *TrsCReactor { return &TrsCReactor{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReactorScenario[*TrsCReactor](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "order-1", TrsCRoutedPaymentReceived{Amount: 25}); err != nil {
        t.Fatal(err)
    }
    chronicletest.ShouldHaveProduced[TrsCPaymentRouteObserved](t, scenario.Produced(),
        func(observed TrsCPaymentRouteObserved) bool { return observed.Amount == 25 })
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrsGOrderShipped struct {
    OrderID string `json:"orderId"`
    Carrier string `json:"carrier"`
}

type TrsGOrderMarked struct {
    OrderID string `json:"orderId"`
}

type TrsGReactor struct{}

func (*TrsGReactor) OrderShipped(event TrsGOrderShipped) TrsGOrderMarked {
    return TrsGOrderMarked{OrderID: event.OrderID}
}

func TestTrsG(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrsGOrderShipped](registry, events.WithID("trs-g-order-shipped")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrsGOrderMarked](registry, events.WithID("trs-g-order-marked")); err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReactor[*TrsGReactor](registry, func() *TrsGReactor { return &TrsGReactor{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReactorScenario[*TrsGReactor](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "order-1", TrsGOrderShipped{OrderID: "order-1", Carrier: "DHL"}); err != nil {
        t.Fatal(err)
    }
    chronicletest.ShouldHaveProduced[TrsGOrderMarked](t, scenario.Produced(),
        func(marked TrsGOrderMarked) bool { return marked.OrderID == "order-1" })
}
```

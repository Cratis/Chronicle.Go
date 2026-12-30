```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrmRedOrderCreated struct {
    OrderID string `json:"orderId"`
}

type TrmRedItemAdded struct {
    Price float64 `json:"price"`
}

type TrmRedOrderSummary struct {
    ID      string  `json:"id" chronicle:"key"`
    OrderID string  `json:"orderId"`
    Total   float64 `json:"total"`
}

type TrmRedOrderSummaryReducer struct{}

func (TrmRedOrderSummaryReducer) OrderCreated(event TrmRedOrderCreated, _ *TrmRedOrderSummary, ec events.Context) *TrmRedOrderSummary {
    return &TrmRedOrderSummary{ID: string(ec.SourceID), OrderID: event.OrderID}
}

func (TrmRedOrderSummaryReducer) ItemAdded(event TrmRedItemAdded, current *TrmRedOrderSummary) *TrmRedOrderSummary {
    next := *current
    next.Total += event.Price
    return &next
}

func TestReadModelScenarioReducer(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmRedOrderCreated](registry, events.WithID("trm-red-order-created")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrmRedItemAdded](registry, events.WithID("trm-red-item-added")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[TrmRedOrderSummary](registry)
    if err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReducer[TrmRedOrderSummaryReducer](registry, model, func() TrmRedOrderSummaryReducer { return TrmRedOrderSummaryReducer{} }); err != nil {
        t.Fatal(err)
    }

    scenario := chronicletest.NewReadModelScenario[TrmRedOrderSummary](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "order-1", TrmRedOrderCreated{OrderID: "order-1"}, TrmRedItemAdded{Price: 10}, TrmRedItemAdded{Price: 5}); err != nil {
        t.Fatal(err)
    }
    instance, err := scenario.Instance(ctx)
    if err != nil {
        t.Fatal(err)
    }
    if instance.Value.Total != 15 {
        t.Fatalf("total = %v, want 15", instance.Value.Total)
    }
}
```

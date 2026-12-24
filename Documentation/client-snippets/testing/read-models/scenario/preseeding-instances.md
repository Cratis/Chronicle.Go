```go
import (
    "github.com/cratis/chronicle.go/readmodels"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrmSeedOrderCreated struct {
    OrderID string `json:"orderId"`
}

type TrmSeedOrderSummary struct {
    ID    string  `json:"id" chronicle:"key"`
    Total float64 `json:"total"`
}

type TrmSeedReducer struct{}

func (TrmSeedReducer) OrderCreated(_ TrmSeedOrderCreated, current *TrmSeedOrderSummary, ec events.Context) *TrmSeedOrderSummary {
    if current != nil {
        return current
    }
    return &TrmSeedOrderSummary{ID: string(ec.SourceID)}
}

func TestReadModelScenarioPreseeding(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmSeedOrderCreated](registry, events.WithID("trm-seed-order-created")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[TrmSeedOrderSummary](registry)
    if err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReducer[TrmSeedReducer](registry, model, func() TrmSeedReducer { return TrmSeedReducer{} }); err != nil {
        t.Fatal(err)
    }

    scenario := chronicletest.NewReadModelScenario[TrmSeedOrderSummary](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    // Seed the read model service that the production code under test reads from.
    if err := scenario.SeedReadModel("order-1", TrmSeedOrderSummary{ID: "order-1", Total: 99.99}); err != nil {
        t.Fatal(err)
    }
    instance, err := readmodels.For(scenario.ReadModels(), model).Get(ctx, "order-1")
    if err != nil || !instance.Exists || instance.Value.Total != 99.99 {
        t.Fatalf("seeded instance = %+v (%v)", instance, err)
    }
}
```

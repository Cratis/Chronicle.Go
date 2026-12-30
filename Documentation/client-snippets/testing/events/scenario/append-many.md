```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TestingScenarioItemAddedToCart struct {
    ItemID string `json:"itemId"`
}

type TestingScenarioItemQuantityAdjusted struct {
    ItemID   string `json:"itemId"`
    Quantity int32  `json:"quantity"`
}

func TestScenarioAppendMany(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestingScenarioItemAddedToCart](registry, events.WithID("testing-scenario-item-added-to-cart")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TestingScenarioItemQuantityAdjusted](registry, events.WithID("testing-scenario-item-quantity-adjusted")); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry, Engine: chronicletest.Substitute})

    result, err := scenario.EventLog().AppendMany(context.Background(), "cart-1", []any{
        TestingScenarioItemAddedToCart{ItemID: "item-1"},
        TestingScenarioItemAddedToCart{ItemID: "item-2"},
        TestingScenarioItemQuantityAdjusted{ItemID: "item-1", Quantity: 3},
    })
    if err != nil {
        t.Fatal(err)
    }
    if err := result.Err(); err != nil {
        t.Fatal(err)
    }
}
```

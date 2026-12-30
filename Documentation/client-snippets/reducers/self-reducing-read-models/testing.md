```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type SrTBalanceAdded struct {
    Amount float64 `json:"amount"`
}

type SrTBalanceCleared struct{}

type SrTAccountBalance struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance"`
}

func (SrTAccountBalance) Added(event SrTBalanceAdded, current *SrTAccountBalance, ec events.Context) *SrTAccountBalance {
    next := SrTAccountBalance{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Balance += event.Amount
    return &next
}

// Returning nil removes the instance.
func (SrTAccountBalance) Cleared(SrTBalanceCleared, *SrTAccountBalance) *SrTAccountBalance { return nil }

func TestWhenRecreatingASelfReducedBalance(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[SrTBalanceAdded](registry, events.WithID("srt-balance-added")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[SrTBalanceCleared](registry, events.WithID("srt-balance-cleared")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[SrTAccountBalance](registry)
    if err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReducer[SrTAccountBalance](registry, model, func() SrTAccountBalance { return SrTAccountBalance{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReadModelScenario[SrTAccountBalance](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()

    if err := scenario.Given(ctx, "account-42", SrTBalanceAdded{Amount: 10}, SrTBalanceAdded{Amount: 5}); err != nil {
        t.Fatal(err)
    }
    before, err := scenario.Instance(ctx)
    if err != nil || before.Value.Balance != 15 {
        t.Fatalf("before removal = %+v (%v)", before.Value, err)
    }
    if err := scenario.Given(ctx, "account-42", SrTBalanceCleared{}); err != nil {
        t.Fatal(err)
    }
    after, err := scenario.Instance(ctx)
    if err != nil || after.Exists {
        t.Fatalf("expected the instance to be removed, got %+v (%v)", after, err)
    }
    if err := scenario.Given(ctx, "account-42", SrTBalanceAdded{Amount: 2}); err != nil {
        t.Fatal(err)
    }
    recreated, err := scenario.Instance(ctx)
    if err != nil || recreated.Value.Balance != 2 {
        t.Fatalf("after removal = %+v (%v)", recreated.Value, err)
    }
}
```

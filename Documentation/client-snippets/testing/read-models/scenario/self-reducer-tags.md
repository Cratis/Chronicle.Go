```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reducers"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrmTagsBalanceAdded struct {
    Amount float64 `json:"amount"`
}

// A self-reducing read model: the type is the read model and the reducer that folds it.
type TrmTagsSelfBalance struct {
    ID      string  `json:"id" chronicle:"key"`
    Balance float64 `json:"balance"`
}

func (TrmTagsSelfBalance) Reduce(event TrmTagsBalanceAdded, current *TrmTagsSelfBalance, ec events.Context) *TrmTagsSelfBalance {
    next := TrmTagsSelfBalance{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Balance += event.Amount
    return &next
}

func TestTrmTags(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmTagsBalanceAdded](registry, events.WithID("trm-tags-balance-added"), events.WithTags("origin")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[TrmTagsSelfBalance](registry)
    if err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReducer[TrmTagsSelfBalance](registry, model, func() TrmTagsSelfBalance { return TrmTagsSelfBalance{} },
        reducers.WithEventTagFilter("accepted"),
        reducers.WithEventSourceType("Account"),
        reducers.WithEventStreamType("Payments")); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReadModelScenario[TrmTagsSelfBalance](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()

    if err := scenario.Given(ctx, "account-1", TrmTagsBalanceAdded{Amount: 10}); err != nil {
        t.Fatal(err)
    }
    if _, err := scenario.Instance(ctx); err != nil {
        t.Fatal(err)
    }
}
```

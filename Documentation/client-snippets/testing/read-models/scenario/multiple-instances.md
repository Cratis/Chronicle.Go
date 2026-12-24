```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrmMultiCounted struct{}

type TrmMultiCounter struct {
    ID    string `json:"id" chronicle:"key"`
    Count int32  `json:"count"`
}

type TrmMultiReducer struct{}

func (TrmMultiReducer) Counted(_ TrmMultiCounted, current *TrmMultiCounter, ec events.Context) *TrmMultiCounter {
    next := TrmMultiCounter{ID: string(ec.SourceID)}
    if current != nil {
        next = *current
    }
    next.Count++
    return &next
}

func TestReadModelScenarioMultipleInstances(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmMultiCounted](registry, events.WithID("trm-multi-counted")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[TrmMultiCounter](registry)
    if err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReducer[TrmMultiReducer](registry, model, func() TrmMultiReducer { return TrmMultiReducer{} }); err != nil {
        t.Fatal(err)
    }

    scenario := chronicletest.NewReadModelScenario[TrmMultiCounter](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "a", TrmMultiCounted{}, TrmMultiCounted{}); err != nil {
        t.Fatal(err)
    }
    if err := scenario.Given(ctx, "b", TrmMultiCounted{}); err != nil {
        t.Fatal(err)
    }
    // With several sources, Instance is ambiguous: read each by key, or all of them.
    a, err := scenario.InstanceFor(ctx, "a")
    if err != nil || a.Value.Count != 2 {
        t.Fatalf("a = %+v (%v)", a, err)
    }
    all, err := scenario.Instances(ctx)
    if err != nil || len(all) != 2 {
        t.Fatalf("instances = %d (%v)", len(all), err)
    }
}
```

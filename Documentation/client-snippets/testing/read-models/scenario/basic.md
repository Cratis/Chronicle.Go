```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrmBSomeEvent struct {
    Value string `json:"value"`
}

type TrmBSomeOtherEvent struct {
    Value int32 `json:"value"`
}

type TrmBMyReadModel struct {
    ID    string `json:"id" chronicle:"key"`
    Value string `json:"value"`
}

type TrmBReducer struct{}

func (TrmBReducer) SomeEvent(event TrmBSomeEvent, current *TrmBMyReadModel, ec events.Context) *TrmBMyReadModel {
    return &TrmBMyReadModel{ID: string(ec.SourceID), Value: event.Value}
}

func TestReadModelScenarioBasic(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmBSomeEvent](registry, events.WithID("trm-b-some-event")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrmBSomeOtherEvent](registry, events.WithID("trm-b-some-other-event")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[TrmBMyReadModel](registry)
    if err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReducer[TrmBReducer](registry, model, func() TrmBReducer { return TrmBReducer{} }); err != nil {
        t.Fatal(err)
    }

    scenario := chronicletest.NewReadModelScenario[TrmBMyReadModel](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    // The event the read model does not subscribe to is ignored.
    if err := scenario.Given(ctx, "event-source-1", TrmBSomeEvent{Value: "expected value"}, TrmBSomeOtherEvent{Value: 42}); err != nil {
        t.Fatal(err)
    }
    instance, err := scenario.Instance(ctx)
    if err != nil {
        t.Fatal(err)
    }
    if instance.Value.Value != "expected value" {
        t.Fatalf("value = %q", instance.Value.Value)
    }
}
```

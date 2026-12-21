```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrsASomeEvent struct {
    Value string `json:"value"`
}

type TrsASomeOtherEvent struct {
    Value int32 `json:"value"`
}

type TrsAHandled struct {
    Value string `json:"value"`
}

type TrsAReactor struct{}

func (*TrsAReactor) SomeEvent(event TrsASomeEvent) TrsAHandled {
    return TrsAHandled{Value: event.Value}
}

func TestTrsA(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrsASomeEvent](registry, events.WithID("trs-a-some-event")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrsASomeOtherEvent](registry, events.WithID("trs-a-some-other-event")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrsAHandled](registry, events.WithID("trs-a-handled")); err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReactor[*TrsAReactor](registry, func() *TrsAReactor { return &TrsAReactor{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReactorScenario[*TrsAReactor](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    // Only SomeEvent is handled; the reactor ignores SomeOtherEvent.
    if err := scenario.Given(ctx, "event-source-1", TrsASomeEvent{Value: "expected value"}, TrsASomeOtherEvent{Value: 42}); err != nil {
        t.Fatal(err)
    }
    chronicletest.ShouldHaveProduced[TrsAHandled](t, scenario.Produced(),
        func(handled TrsAHandled) bool { return handled.Value == "expected value" })
}
```

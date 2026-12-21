```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrsBVibeStarted struct {
    Host string `json:"host"`
}

type TrsBReminderRequested struct {
    Host string `json:"host"`
}

type TrsBReactor struct{}

func (*TrsBReactor) VibeStarted(event TrsBVibeStarted) TrsBReminderRequested {
    return TrsBReminderRequested{Host: event.Host}
}

func TestTrsB(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrsBVibeStarted](registry, events.WithID("trs-b-vibe-started")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrsBReminderRequested](registry, events.WithID("trs-b-reminder-requested")); err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReactor[*TrsBReactor](registry, func() *TrsBReactor { return &TrsBReactor{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReactorScenario[*TrsBReactor](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "vibe-1", TrsBVibeStarted{Host: "Jane"}); err != nil {
        t.Fatal(err)
    }
    chronicletest.ShouldHaveProduced[TrsBReminderRequested](t, scenario.Produced(),
        func(reminder TrsBReminderRequested) bool { return reminder.Host == "Jane" })
}
```

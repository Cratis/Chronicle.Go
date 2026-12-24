```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "os"
    "fmt"
)

type TestingScenarioRedactNoteWritten struct {
    Text string `json:"text"`
}

func TestScenarioRedact(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestingScenarioRedactNoteWritten](registry, events.WithID("testing-scenario-redact-note-written")); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    ctx := context.Background()

    appended, err := scenario.EventLog().Append(ctx, "member-1", TestingScenarioRedactNoteWritten{Text: "Call me at 555-0100"})
    if err != nil {
        t.Fatal(err)
    }
    if err := scenario.EventLog().Redact(ctx, *appended.Position, "Subject asked for erasure"); err != nil {
        t.Fatal(err)
    }
    history, err := scenario.EventLog().ReadFrom(ctx, 0, eventsequences.FromFilter{})
    if err != nil {
        t.Fatal(err)
    }
    fmt.Println(history[0].Context.EventType.ID)
}
```

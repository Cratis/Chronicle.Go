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

type TestingScenarioManualCloseReportEdited struct {
    Text string `json:"text"`
}

func TestScenarioManualClose(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestingScenarioManualCloseReportEdited](registry, events.WithID("testing-scenario-manual-close-report-edited")); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    ctx := context.Background()

    closedAt, err := scenario.EventLog().CompleteStream(ctx, "monthly-report", "2026-04")
    if err != nil {
        t.Fatal(err)
    }
    fmt.Println("Closed at", closedAt)

    result, err := scenario.EventLog().AppendWithMetadata(ctx, "report-1", TestingScenarioManualCloseReportEdited{Text: "Late edit"},
        eventsequences.WithRoute(eventsequences.Route{StreamType: "monthly-report", StreamID: "2026-04"}))
    if err != nil {
        t.Fatal(err)
    }
    if len(result.Result().ConstraintViolations) == 0 {
        t.Fatal("expected the closed stream to refuse the append")
    }
}
```

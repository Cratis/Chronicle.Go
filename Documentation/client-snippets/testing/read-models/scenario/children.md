```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "os"
)

type TrmChTimesheetStarted struct {
    Year int32 `json:"year"`
}

type TrmChDayRecorded struct {
    Day   string  `json:"day"`
    Hours float64 `json:"hours"`
}

type TrmChTimesheetDay struct {
    Day   string  `json:"day"`
    Hours float64 `json:"hours"`
}

type TrmChTimesheet struct {
    ID   string              `json:"id" chronicle:"key"`
    Year int32               `json:"year" chronicle:"set(TrmChTimesheetStarted,from=year)"`
    Days []TrmChTimesheetDay `json:"days" chronicle:"children(TrmChDayRecorded,key=day,identified-by=day)"`
}

func TestTrmCh(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrmChTimesheetStarted](registry, events.WithID("trm-ch-timesheet-started")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrmChDayRecorded](registry, events.WithID("trm-ch-day-recorded")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterReadModel[TrmChTimesheet](registry); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReadModelScenario[TrmChTimesheet](t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    ctx := context.Background()

    if err := scenario.Given(ctx, "timesheet-1",
        TrmChTimesheetStarted{Year: 2026},
        TrmChDayRecorded{Day: "2026-06-01", Hours: 7.5},
        TrmChDayRecorded{Day: "2026-06-02", Hours: 8}); err != nil {
        t.Fatal(err)
    }
    instance, err := scenario.Instance(ctx)
    if err != nil || len(instance.Value.Days) != 2 {
        t.Fatalf("unexpected instance %+v (%v)", instance.Value, err)
    }
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "os"
    "github.com/google/uuid"
)

type TestSliceCBookAdded struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

func TestAndTheIsbnAlreadyExists(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestSliceCBookAdded](registry, events.WithID("test-slice-c-book-added"),
        events.WithUnique(events.Unique{Name: "TestSliceUniqueIsbn"})); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    chronicletest.RequireFidelity(t, scenario.Fidelity(), chronicletest.Constraints)
    ctx := context.Background()

    if err := scenario.Given(ctx, events.SourceID(uuid.NewString()), TestSliceCBookAdded{Title: "The Pragmatic Programmer", Isbn: "978-0135957059"}); err != nil {
        t.Fatal(err)
    }
    result, err := scenario.EventLog().Append(ctx, events.SourceID(uuid.NewString()), TestSliceCBookAdded{Title: "A different title", Isbn: "978-0135957059"})
    if err != nil {
        t.Fatal(err)
    }

    t.Run("should report a constraint violation", func(t *testing.T) {
        if len(result.ConstraintViolations) == 0 {
            t.Fatal("expected a constraint violation")
        }
    })
    t.Run("should name the unique isbn constraint", func(t *testing.T) {
        if got := result.ConstraintViolations[0].ConstraintName; got != "TestSliceUniqueIsbn" {
            t.Fatalf("unexpected constraint %q", got)
        }
    })
}
```

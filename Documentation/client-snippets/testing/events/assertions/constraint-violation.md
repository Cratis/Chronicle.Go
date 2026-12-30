```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "os"
)

type TestingAssertionsAuthorRegistered struct {
    Name string `json:"name"`
}

func TestAssertionsConstraintViolation(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestingAssertionsAuthorRegistered](registry, events.WithID("testing-assertions-author-registered"),
        events.WithUnique(events.Unique{Name: "TestingAssertionsUniqueAuthorName"})); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    chronicletest.RequireFidelity(t, scenario.Fidelity(), chronicletest.Constraints)
    ctx := context.Background()
    if err := scenario.Given(ctx, "author-1", TestingAssertionsAuthorRegistered{Name: "Jane Smith"}); err != nil {
        t.Fatal(err)
    }
    result, err := scenario.EventLog().Append(ctx, "author-2", TestingAssertionsAuthorRegistered{Name: "Jane Smith"})
    if err != nil {
        t.Fatal(err)
    }
    if len(result.ConstraintViolations) == 0 {
        t.Fatal("expected constraint violations")
    }
    if result.ConstraintViolations[0].ConstraintName != "TestingAssertionsUniqueAuthorName" {
        t.Fatalf("unexpected constraint %q", result.ConstraintViolations[0].ConstraintName)
    }
}
```

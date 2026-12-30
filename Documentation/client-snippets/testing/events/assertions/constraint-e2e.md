```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "os"
)

// An Email is a domain value; uniqueness works on it like on any other property.
type TestingAssertionsEmail string

type TestingAssertionsAuthorRegisteredWithEmail struct {
    Email TestingAssertionsEmail `json:"email"`
}

func TestAssertionsConstraintEndToEnd(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestingAssertionsAuthorRegisteredWithEmail](registry, events.WithID("testing-assertions-author-registered-with-email"),
        events.WithUnique(events.Unique{Name: "TestingAssertionsUniqueAuthorEmail"})); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    chronicletest.RequireFidelity(t, scenario.Fidelity(), chronicletest.Constraints)
    ctx := context.Background()

    if err := scenario.Given(ctx, "author-1", TestingAssertionsAuthorRegisteredWithEmail{Email: "jane@example.com"}); err != nil {
        t.Fatal(err)
    }
    result, err := scenario.EventLog().Append(ctx, "author-2", TestingAssertionsAuthorRegisteredWithEmail{Email: "jane@example.com"})
    if err != nil {
        t.Fatal(err)
    }

    t.Run("should have a constraint violation", func(t *testing.T) {
        if len(result.ConstraintViolations) == 0 {
            t.Fatal("expected a constraint violation")
        }
    })
    t.Run("should name the unique author email constraint", func(t *testing.T) {
        if got := result.ConstraintViolations[0].ConstraintName; got != "TestingAssertionsUniqueAuthorEmail" {
            t.Fatalf("unexpected constraint %q", got)
        }
    })
}
```

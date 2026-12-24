```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TestingScenarioAuthorRegistered struct {
    Name string `json:"name"`
}

type TestingScenarioBookAdded struct {
    Title string `json:"title"`
}

func TestAddingABookToAnAuthor(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestingScenarioAuthorRegistered](registry, events.WithID("testing-scenario-author-registered")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TestingScenarioBookAdded](registry, events.WithID("testing-scenario-book-added")); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry, Engine: chronicletest.Substitute})
    ctx := context.Background()
    if err := scenario.Given(ctx, "author-1", TestingScenarioAuthorRegistered{Name: "Jane Smith"}); err != nil {
        t.Fatal(err)
    }

    result, err := scenario.EventLog().Append(ctx, "author-1", TestingScenarioBookAdded{Title: "Clean Code"})
    if err != nil {
        t.Fatal(err)
    }

    t.Run("should append successfully", func(t *testing.T) {
        if err := result.Err(); err != nil {
            t.Fatal(err)
        }
    })
    t.Run("should have appended the book added event", func(t *testing.T) {
        history, err := scenario.EventLog().ReadSource(ctx, "author-1", eventsequences.SourceFilter{})
        if err != nil {
            t.Fatal(err)
        }
        if len(history) != 2 {
            t.Fatalf("got %d events, want 2", len(history))
        }
    })
}
```

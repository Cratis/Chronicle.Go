```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TestingScenarioAuthorRegistered struct {
    Name string `json:"name"`
}

type TestingScenarioBookAdded struct {
    Title string `json:"title"`
}

func TestScenarioGiven(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestingScenarioAuthorRegistered](registry, events.WithID("testing-scenario-author-registered")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TestingScenarioBookAdded](registry, events.WithID("testing-scenario-book-added")); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry, Engine: chronicletest.Substitute})
    ctx := context.Background()
    if err := scenario.Given(ctx, "author-1", TestingScenarioAuthorRegistered{Name: "John Doe"}, TestingScenarioBookAdded{Title: "Clean Code"}); err != nil {
        t.Fatal(err)
    }
    result, err := scenario.EventLog().Append(ctx, "author-1", TestingScenarioBookAdded{Title: "The Pragmatic Programmer"})
    if err != nil {
        t.Fatal(err)
    }
    if err := result.Err(); err != nil {
        t.Fatal(err)
    }
}
```

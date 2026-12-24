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

func TestScenarioGivenMultipleSources(t *testing.T) {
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
    if err := scenario.Given(ctx, "author-2", TestingScenarioAuthorRegistered{Name: "John Doe"}); err != nil {
        t.Fatal(err)
    }
}
```

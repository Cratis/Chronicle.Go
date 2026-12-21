```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TestingSeqAuthorRegistered struct {
    Name string `json:"name"`
}

type TestingSeqBookAdded struct {
    Title string `json:"title"`
}

func TestAppendedEventAtPosition(t *testing.T) {
    registry := chronicle.NewRegistry()
    authorRegistered, err := chronicle.RegisterEvent[TestingSeqAuthorRegistered](registry, events.WithID("testing-seq-author-registered"))
    if err != nil {
        t.Fatal(err)
    }
    bookAdded, err := chronicle.RegisterEvent[TestingSeqBookAdded](registry, events.WithID("testing-seq-book-added"))
    if err != nil {
        t.Fatal(err)
    }
    _, _ = authorRegistered, bookAdded
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "author-1", TestingSeqAuthorRegistered{Name: "Jane Smith"}, TestingSeqBookAdded{Title: "Clean Code"}); err != nil {
        t.Fatal(err)
    }
    history, err := scenario.EventLog().ReadFrom(ctx, 0, eventsequences.FromFilter{})
    if err != nil {
        t.Fatal(err)
    }
    if history[0].Context.EventType != authorRegistered.Ref() {
        t.Fatalf("position 0 holds %v", history[0].Context.EventType)
    }
    if history[1].Context.EventType != bookAdded.Ref() {
        t.Fatalf("position 1 holds %v", history[1].Context.EventType)
    }
}
```

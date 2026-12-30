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

func TestRegisteringAnAuthorAndAddingABook(t *testing.T) {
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
    if err := scenario.Given(ctx, "author-1", TestingSeqAuthorRegistered{Name: "Jane Smith"}); err != nil {
        t.Fatal(err)
    }
    result, err := scenario.EventLog().Append(ctx, "author-1", TestingSeqBookAdded{Title: "Clean Code"})
    if err != nil || result.Err() != nil {
        t.Fatalf("append failed: %v %v", err, result.Err())
    }

    t.Run("should append both events in order", func(t *testing.T) {
        history, err := scenario.EventLog().ReadSource(ctx, "author-1", eventsequences.SourceFilter{})
        if err != nil {
            t.Fatal(err)
        }
        if len(history) != 2 || history[0].Context.EventType != authorRegistered.Ref() || history[1].Context.EventType != bookAdded.Ref() {
            t.Fatalf("unexpected history: %+v", history)
        }
    })
    t.Run("should have the tail at position 1", func(t *testing.T) {
        tail, _, err := scenario.EventLog().Tail(ctx, eventsequences.TailFilter{})
        if err != nil || tail != 1 {
            t.Fatalf("tail = %d (%v)", tail, err)
        }
    })
}
```

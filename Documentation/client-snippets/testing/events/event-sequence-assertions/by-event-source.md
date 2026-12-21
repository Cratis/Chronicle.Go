```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "encoding/json"
)

type TestingSeqAuthorRegistered struct {
    Name string `json:"name"`
}

type TestingSeqBookAdded struct {
    Title string `json:"title"`
}

func TestAppendedEventByEventSource(t *testing.T) {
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
    if err := scenario.Given(ctx, "author-2", TestingSeqAuthorRegistered{Name: "John Doe"}); err != nil {
        t.Fatal(err)
    }

    // Everything one event source appended.
    author1, err := scenario.EventLog().ReadSource(ctx, "author-1", eventsequences.SourceFilter{})
    if err != nil || len(author1) != 1 {
        t.Fatalf("expected one event for author-1, got %d (%v)", len(author1), err)
    }
    var registered TestingSeqAuthorRegistered
    if err := json.Unmarshal(author1[0].Content, &registered); err != nil || registered.Name != "Jane Smith" {
        t.Fatalf("unexpected content %s (%v)", author1[0].Content, err)
    }
}
```

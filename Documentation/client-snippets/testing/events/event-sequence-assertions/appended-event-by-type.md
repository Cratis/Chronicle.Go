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

func TestAppendedEventByType(t *testing.T) {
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
    // Every event of the type, whichever position it is at.
    authors, err := scenario.EventLog().ReadFrom(ctx, 0, eventsequences.FromFilter{EventTypes: []events.TypeRef{authorRegistered.Ref()}})
    if err != nil || len(authors) != 1 {
        t.Fatalf("expected one author registered event, got %d (%v)", len(authors), err)
    }
    books, err := scenario.EventLog().ReadFrom(ctx, 0, eventsequences.FromFilter{EventTypes: []events.TypeRef{bookAdded.Ref()}})
    if err != nil || len(books) != 1 {
        t.Fatalf("expected one book added event, got %d (%v)", len(books), err)
    }
}
```

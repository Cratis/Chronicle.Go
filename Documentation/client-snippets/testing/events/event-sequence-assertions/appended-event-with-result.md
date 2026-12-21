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

func TestAppendedEventWithResult(t *testing.T) {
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
    result, err := scenario.EventLog().Append(ctx, "author-1", TestingSeqAuthorRegistered{Name: "Jane Smith"})
    if err != nil {
        t.Fatal(err)
    }
    if err := result.Err(); err != nil {
        t.Fatal(err)
    }
    source := events.SourceID("author-1")
    appended, err := scenario.EventLog().ReadFrom(ctx, 0, eventsequences.FromFilter{SourceID: &source})
    if err != nil || len(appended) == 0 {
        t.Fatalf("no events read (%v)", err)
    }
    var author TestingSeqAuthorRegistered
    if err := json.Unmarshal(appended[len(appended)-1].Content, &author); err != nil || author.Name != "Jane Smith" {
        t.Fatalf("unexpected content %s (%v)", appended[len(appended)-1].Content, err)
    }
}
```

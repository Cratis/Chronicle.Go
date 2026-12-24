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

func TestAppendedEventValidatorNoSequence(t *testing.T) {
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
    history, err := scenario.EventLog().ReadSource(ctx, "author-1", eventsequences.SourceFilter{EventTypes: []events.TypeRef{authorRegistered.Ref()}})
    if err != nil {
        t.Fatal(err)
    }
    matched := false
    for _, appended := range history {
        var author TestingSeqAuthorRegistered
        if err := json.Unmarshal(appended.Content, &author); err != nil {
            t.Fatal(err)
        }
        if author.Name == "Jane Smith" {
            matched = true
        }
    }
    if !matched {
        t.Fatal("no author registered event named Jane Smith")
    }
}
```

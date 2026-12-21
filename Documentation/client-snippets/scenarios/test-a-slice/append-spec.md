```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "github.com/google/uuid"
)

type TestSliceBookAdded struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

type TestSliceBookBorrowed struct {
    BorrowedBy string `json:"borrowedBy"`
}

func TestWhenAddingABook(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestSliceBookAdded](registry, events.WithID("test-slice-book-added")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TestSliceBookBorrowed](registry, events.WithID("test-slice-book-borrowed")); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewEventScenario(t, chronicletest.Config{Registry: registry})
    ctx := context.Background()

    result, err := scenario.EventLog().Append(ctx, events.SourceID(uuid.NewString()), TestSliceBookAdded{Title: "The Pragmatic Programmer", Isbn: "978-0135957059"})
    if err != nil {
        t.Fatal(err)
    }

    t.Run("should be successful", func(t *testing.T) {
        if err := result.Err(); err != nil {
            t.Fatal(err)
        }
    })
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
    "os"
    "github.com/google/uuid"
)

type TestSliceRBookAdded struct {
    Title string `json:"title"`
}

type TestSliceRBookBorrowed struct {
    BorrowedBy string `json:"borrowedBy"`
}

type TestSliceRBook struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      string  `json:"title" chronicle:"set(TestSliceRBookAdded)"`
    OnLoan     bool    `json:"onLoan" chronicle:"value(TestSliceRBookBorrowed,value=true)"`
    BorrowedBy *string `json:"borrowedBy" chronicle:"set(TestSliceRBookBorrowed,from=borrowedBy)"`
}

func TestWhenABookIsBorrowed(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TestSliceRBookAdded](registry, events.WithID("test-slice-r-book-added")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TestSliceRBookBorrowed](registry, events.WithID("test-slice-r-book-borrowed")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterReadModel[TestSliceRBook](registry); err != nil {
        t.Fatal(err)
    }
    // Projection evaluation belongs to the kernel, so this scenario runs against a development kernel.
    scenario := chronicletest.NewReadModelScenario[TestSliceRBook](t, chronicletest.Config{Registry: registry, Engine: chronicletest.Kernel, ConnectionString: os.Getenv("CHRONICLE_INTEGRATION_CONNECTION_STRING"), Development: true})
    ctx := context.Background()

    if err := scenario.Given(ctx, events.SourceID(uuid.NewString()), TestSliceRBookAdded{Title: "The Pragmatic Programmer"}, TestSliceRBookBorrowed{BorrowedBy: "Jane"}); err != nil {
        t.Fatal(err)
    }
    book, err := scenario.Instance(ctx)
    if err != nil {
        t.Fatal(err)
    }
    t.Run("should be on loan", func(t *testing.T) {
        if !book.Value.OnLoan {
            t.Fatal("expected the book to be on loan")
        }
    })
    t.Run("should record who borrowed it", func(t *testing.T) {
        if book.Value.BorrowedBy == nil || *book.Value.BorrowedBy != "Jane" {
            t.Fatalf("borrowed by = %v", book.Value.BorrowedBy)
        }
    })
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type BookRegistered struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

type BookBorrowed struct {
    MemberName string `json:"memberName"`
}

type BookReturned struct{}

func registerBookEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[BookRegistered](registry, events.WithID("book-registered")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[BookBorrowed](registry, events.WithID("book-borrowed")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[BookReturned](registry, events.WithID("book-returned"))
    return err
}
```

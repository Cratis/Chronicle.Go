```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type GetStartedBookAdded struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

type GetStartedBookBorrowed struct {
    MemberName string `json:"memberName"`
}

type GetStartedBookReturned struct{}

func registerGetStartedEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[GetStartedBookAdded](registry, events.WithID("get-started-book-added")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[GetStartedBookBorrowed](registry, events.WithID("get-started-book-borrowed")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[GetStartedBookReturned](registry, events.WithID("get-started-book-returned"))
    return err
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CsBookRegistered struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

type CsBookBorrowed struct {
    MemberName string `json:"memberName"`
}

type CsBookReturned struct{}

// MemberName is personal data. It is marked as such on the read models that hold it.
func registerChoosingStyleEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CsBookRegistered](registry, events.WithID("choosing-style-book-registered")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[CsBookBorrowed](registry, events.WithID("choosing-style-book-borrowed")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CsBookReturned](registry, events.WithID("choosing-style-book-returned"))
    return err
}
```

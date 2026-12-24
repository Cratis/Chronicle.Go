```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type BookBorrowed struct {
    MemberName string `json:"memberName"`
}

type BookReturned struct{}

func registerLendingEvents(registry *chronicle.Registry) (events.Type[BookBorrowed], events.Type[BookReturned], error) {
    borrowed, err := chronicle.RegisterEvent[BookBorrowed](registry, events.WithID("book-borrowed"))
    if err != nil {
        return borrowed, events.Type[BookReturned]{}, err
    }
    returned, err := chronicle.RegisterEvent[BookReturned](registry, events.WithID("book-returned"))
    return borrowed, returned, err
}
```

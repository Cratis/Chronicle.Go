```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "fmt"
)

type GetStartedReactorBookReturned struct{}

type GetStartedBookReturnedNotifier struct{}

func (*GetStartedBookReturnedNotifier) Returned(event GetStartedReactorBookReturned, ec events.Context) {
    // ec.SourceID is the book this happened to.
    fmt.Printf("Book %s was returned - notify the next member in line.\n", ec.SourceID)
}

func registerGetStartedBookReturnedNotifier(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[GetStartedReactorBookReturned](registry, events.WithID("get-started-reactor-book-returned")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*GetStartedBookReturnedNotifier](registry, func() *GetStartedBookReturnedNotifier { return &GetStartedBookReturnedNotifier{} })
}
```

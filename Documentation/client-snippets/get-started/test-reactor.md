```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "fmt"
)

type TestReactorEvent struct {
    Message string `json:"message"`
}

// The reactor does something when it happens.
type TestReactor struct{}

func (*TestReactor) React(event TestReactorEvent) {
    fmt.Println("Received event with message:", event.Message)
}

func registerTestReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TestReactorEvent](registry, events.WithID("test-reactor-event")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*TestReactor](registry, func() *TestReactor { return &TestReactor{} })
}
```

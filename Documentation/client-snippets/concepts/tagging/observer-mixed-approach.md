```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type TgO4Happened struct {
    Data string `json:"data"`
}

func registerTgO4Reactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TgO4Happened](registry, events.WithID("tg-o4-happened")); err != nil {
        return err
    }
    // Tags only label the reactor; they never filter which events it receives.
    return chronicle.RegisterReactorHandler(registry, "tg-o4",
        func(ctx context.Context, event TgO4Happened) error {
            return nil
        },
        reactors.WithTags("Notifications", "SMS", "Customer"))
}
```

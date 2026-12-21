```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type TgO1Happened struct {
    Data string `json:"data"`
}

func registerTgO1Reactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TgO1Happened](registry, events.WithID("tg-o1-happened")); err != nil {
        return err
    }
    // Tags only label the reactor; they never filter which events it receives.
    return chronicle.RegisterReactorHandler(registry, "tg-o1",
        func(ctx context.Context, event TgO1Happened) error {
            return nil
        },
        reactors.WithTags("Notifications"))
}
```

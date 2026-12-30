```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type TgO2Happened struct {
    Data string `json:"data"`
}

func registerTgO2Reactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TgO2Happened](registry, events.WithID("tg-o2-happened")); err != nil {
        return err
    }
    // Tags only label the reactor; they never filter which events it receives.
    return chronicle.RegisterReactorHandler(registry, "tg-o2",
        func(ctx context.Context, event TgO2Happened) error {
            return nil
        },
        reactors.WithTags("Notifications", "Customer", "Email"))
}
```

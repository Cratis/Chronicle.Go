```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type TgO3Happened struct {
    Data string `json:"data"`
}

func registerTgO3Reactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TgO3Happened](registry, events.WithID("tg-o3-happened")); err != nil {
        return err
    }
    // Tags only label the reactor; they never filter which events it receives.
    return chronicle.RegisterReactorHandler(registry, "tg-o3",
        func(ctx context.Context, event TgO3Happened) error {
            return nil
        },
        reactors.WithTags("Integration", "ExternalAPI", "Inventory"))
}
```

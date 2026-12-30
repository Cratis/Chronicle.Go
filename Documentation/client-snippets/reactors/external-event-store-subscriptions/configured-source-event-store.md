```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type ConfiguredSourceUserInvited struct {
    UserID string `json:"userId"`
}

func registerConfiguredSourceReactor(registry *chronicle.Registry, hostEventStore string) error {
    if _, err := chronicle.RegisterEvent[ConfiguredSourceUserInvited](registry, events.WithID("configured-source-user-invited")); err != nil {
        return err
    }
    // The reactor reads from the event store the host names, not from the store it is registered in.
    return chronicle.RegisterReactorHandler(registry, "configured-source-user-invited",
        func(ctx context.Context, event ConfiguredSourceUserInvited) error { return nil },
        reactors.WithSourceStore(hostEventStore))
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RxBUserInvited struct {
    UserID string `json:"userId"`
}

func registerRxBReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RxBUserInvited](registry, events.WithID("rx-b-user-invited")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "user-invited", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RxBUserInvited) error {
            return nil
        }),
    },         reactors.WithSourceStore("identity-service"))
}
```

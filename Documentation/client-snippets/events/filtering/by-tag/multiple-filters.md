```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type EfTmCustomerRegistered struct {
    EmailAddress string `json:"emailAddress"`
}



func registerEfTmReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EfTmCustomerRegistered](registry, events.WithID("ef-tm-customer-registered")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandler(registry, "priority-notifications",
        func(ctx context.Context, event EfTmCustomerRegistered) error {
            return nil
        },
        // A reactor with several tags receives events that carry either tag.
        reactors.WithEventTagFilter("vip", "priority"))
}
```

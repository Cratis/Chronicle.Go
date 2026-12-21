```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type EfTgCustomerRegistered struct {
    EmailAddress string `json:"emailAddress"`
}

func registerEfTgCustomer(ctx context.Context, store *chronicle.EventStore, emailAddress string) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), EfTgCustomerRegistered{EmailAddress: emailAddress},
        eventsequences.WithTags("vip", "onboarding"))
    return err
}

func registerEfTgReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EfTgCustomerRegistered](registry, events.WithID("ef-tg-customer-registered")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandler(registry, "vip-welcome",
        func(ctx context.Context, event EfTgCustomerRegistered) error {
            return nil
        },
        reactors.WithEventTagFilter("vip"))
}
```

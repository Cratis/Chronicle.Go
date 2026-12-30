```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type RfACustomerRegistered struct {
    EmailAddress string `json:"emailAddress"`
}

func registerRfAReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RfACustomerRegistered](registry, events.WithID("rf-a-customer-registered")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "customer-welcome", []reactors.Handler{
        reactors.On(func(ctx context.Context, _ RfACustomerRegistered) error {
            return nil
        }),
    },         reactors.WithEventSourceType("customer"))
}

func registerRfACustomer(ctx context.Context, store *chronicle.EventStore, emailAddress string) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), RfACustomerRegistered{EmailAddress: emailAddress},
        eventsequences.WithRoute(eventsequences.Route{SourceType: "customer"}))
    return err
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/google/uuid"
)

type EfStCustomerRegistered struct {
    EmailAddress string `json:"emailAddress"`
}

func registerEfStCustomer(ctx context.Context, store *chronicle.EventStore, emailAddress string) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, events.SourceID(uuid.NewString()), EfStCustomerRegistered{EmailAddress: emailAddress},
        eventsequences.WithRoute(eventsequences.Route{SourceType: "customer"}))
    return err
}

func registerEfStReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EfStCustomerRegistered](registry, events.WithID("ef-st-customer-registered")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandler(registry, "customer-welcome",
        func(ctx context.Context, event EfStCustomerRegistered) error {
            return nil
        },
        reactors.WithEventSourceType("customer"))
}
```

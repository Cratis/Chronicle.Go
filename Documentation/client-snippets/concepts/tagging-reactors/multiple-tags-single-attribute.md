```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "fmt"
)

type TrMultiCustomerRegistered struct {
    Email string `json:"email"`
    Name  string `json:"name"`
}

func registerTrMultiReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TrMultiCustomerRegistered](registry, events.WithID("tr-multi-customer-registered")); err != nil {
        return err
    }
    // Tags only label the reactor; they never filter which events it receives.
    return chronicle.RegisterReactorHandler(registry, "customer-notification",
        func(ctx context.Context, event TrMultiCustomerRegistered) error {
            fmt.Println("Welcome", event.Name)
            return nil
        },
        reactors.WithTags("Notifications", "Customer", "Email"))
}
```

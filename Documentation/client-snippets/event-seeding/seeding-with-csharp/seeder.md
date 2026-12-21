```go
import (
    "github.com/cratis/chronicle.go/seeding"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type EvtSeedingUserRegistered struct {
    Email       string `json:"email"`
    DisplayName string `json:"displayName"`
}

type EvtSeedingEmailVerified struct {
    Email string `json:"email"`
}

type EvtSeedingUserSeeding struct{}

func (EvtSeedingUserSeeding) Seed(builder *seeding.Builder) error {
    seeding.For(builder, "user-123", EvtSeedingUserRegistered{Email: "john@example.com", DisplayName: "John"})
    builder.ForEventSource("user-456",
        EvtSeedingUserRegistered{Email: "jane@example.com", DisplayName: "Jane"},
        EvtSeedingEmailVerified{Email: "jane@example.com"})
    return nil
}

func registerEvtSeedingUserSeeding(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EvtSeedingUserRegistered](registry, events.WithID("evt-seeding-user-registered")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[EvtSeedingEmailVerified](registry, events.WithID("evt-seeding-email-verified")); err != nil {
        return err
    }
    return chronicle.RegisterSeeder(registry, EvtSeedingUserSeeding{})
}
```

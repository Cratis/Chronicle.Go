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

type EvtSeedingProfileUpdated struct {
    DisplayName string `json:"displayName"`
}

type EvtSeedingMixedTypesSeeding struct{}

func (EvtSeedingMixedTypesSeeding) Seed(builder *seeding.Builder) error {
    builder.ForEventSource("user-123",
        EvtSeedingUserRegistered{Email: "john@example.com", DisplayName: "John"},
        EvtSeedingEmailVerified{Email: "john@example.com"},
        EvtSeedingProfileUpdated{DisplayName: "John Doe"})
    return nil
}

func registerEvtSeedingMixedTypesSeeding(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EvtSeedingUserRegistered](registry, events.WithID("evt-seeding-user-registered")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[EvtSeedingEmailVerified](registry, events.WithID("evt-seeding-email-verified")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[EvtSeedingProfileUpdated](registry, events.WithID("evt-seeding-profile-updated")); err != nil {
        return err
    }
    return chronicle.RegisterSeeder(registry, EvtSeedingMixedTypesSeeding{})
}
```

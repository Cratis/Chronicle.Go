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

type EvtSeedingMultipleSameTypeSeeding struct{}

func (EvtSeedingMultipleSameTypeSeeding) Seed(builder *seeding.Builder) error {
    seeding.For(builder, "user-123",
        EvtSeedingUserRegistered{Email: "john@example.com", DisplayName: "John"},
        EvtSeedingUserRegistered{Email: "jane@example.com", DisplayName: "Jane"})
    return nil
}

func registerEvtSeedingMultipleSameTypeSeeding(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EvtSeedingUserRegistered](registry, events.WithID("evt-seeding-user-registered")); err != nil {
        return err
    }
    return chronicle.RegisterSeeder(registry, EvtSeedingMultipleSameTypeSeeding{})
}
```

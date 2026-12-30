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

type EvtSeedingUserFeatureSeeding struct{}

func (EvtSeedingUserFeatureSeeding) Seed(builder *seeding.Builder) error {
    seeding.For(builder, "test-user-1", EvtSeedingUserRegistered{Email: "test1@example.com", DisplayName: "Test User 1"})
    return nil
}

func registerEvtSeedingUserFeatureSeeding(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EvtSeedingUserRegistered](registry, events.WithID("evt-seeding-user-registered")); err != nil {
        return err
    }
    return chronicle.RegisterSeeder(registry, EvtSeedingUserFeatureSeeding{})
}
```

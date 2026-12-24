```go
import (
    "github.com/cratis/chronicle.go/seeding"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/metadata"
)

type EvtSeedingUserRegistered struct {
    Email       string `json:"email"`
    DisplayName string `json:"displayName"`
}

type EvtSeedingDevelopmentSeeding struct{}

func (EvtSeedingDevelopmentSeeding) Seed(builder *seeding.Builder) error {
    // Register this seeder only for development builds, for example behind a build tag or a configuration flag.
    seeding.For(builder.ForNamespace(metadata.DefaultNamespace), "dev-user-1", EvtSeedingUserRegistered{Email: "dev@example.com", DisplayName: "Dev User"})
    return nil
}

func registerEvtSeedingDevelopmentSeeding(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EvtSeedingUserRegistered](registry, events.WithID("evt-seeding-user-registered")); err != nil {
        return err
    }
    return chronicle.RegisterSeeder(registry, EvtSeedingDevelopmentSeeding{})
}
```

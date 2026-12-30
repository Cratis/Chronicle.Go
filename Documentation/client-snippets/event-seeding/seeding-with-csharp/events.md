```go
import (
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

type EvtSeedingOrderPlaced struct {
    UserID string  `json:"userId"`
    Amount float64 `json:"amount"`
}


func registerEvtSeedingEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[EvtSeedingUserRegistered](registry, events.WithID("evt-seeding-user-registered")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[EvtSeedingEmailVerified](registry, events.WithID("evt-seeding-email-verified")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[EvtSeedingProfileUpdated](registry, events.WithID("evt-seeding-profile-updated")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[EvtSeedingOrderPlaced](registry, events.WithID("evt-seeding-order-placed"))
    return err
}
```

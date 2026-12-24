```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU8InvitationSent struct {
    Email string `json:"email" chronicle:"unique(name=\"UniqueInvitedEmail\")"`
}

type CmU8InvitationAccepted struct{}

type CmU8InvitationRevoked struct{}

type CmU8InvitationExpired struct{}

func registerCmU8(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CmU8InvitationSent](registry, events.WithID("cm-u8-invitation-sent")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[CmU8InvitationAccepted](registry, events.WithID("cm-u8-invitation-accepted"), events.WithRemoveConstraints("UniqueInvitedEmail")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[CmU8InvitationRevoked](registry, events.WithID("cm-u8-invitation-revoked"), events.WithRemoveConstraints("UniqueInvitedEmail")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CmU8InvitationExpired](registry, events.WithID("cm-u8-invitation-expired"), events.WithRemoveConstraints("UniqueInvitedEmail"))
    return err
}
```

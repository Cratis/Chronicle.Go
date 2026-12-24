```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU5InvitationSent struct {
    Email string `json:"email" chronicle:"unique(name=\"UniqueInvitationEmail\",sequences=[\"event-log\"])"`
}

type CmU5InvitationRevoked struct{}

func registerCmU5(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CmU5InvitationSent](registry, events.WithID("cm-u5-invitation-sent")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CmU5InvitationRevoked](registry, events.WithID("cm-u5-invitation-revoked"), events.WithRemoveConstraints("UniqueInvitationEmail"))
    return err
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU3InvitationSent struct {
    Email string `json:"email"`
}

type CnU3InvitationRevoked struct{}

func registerCnU3(registry *chronicle.Registry) error {
    invitationSent, err := chronicle.RegisterEvent[CnU3InvitationSent](registry, events.WithID("cn-u3-invitation-sent"))
    if err != nil {
        return err
    }
    invitationRevoked, err := chronicle.RegisterEvent[CnU3InvitationRevoked](registry, events.WithID("cn-u3-invitation-revoked"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueInvitationEmail").
        // InvitationSent is also forwarded to the outbox. Scope the constraint to the event log
        // so the forwarded copy does not claim the email in the outbox's own index.
        ForEventLog().
        On(invitationSent.Descriptor(), "email").
        RemovedWith(invitationRevoked.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

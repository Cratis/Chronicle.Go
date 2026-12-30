```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnU8InvitationSent struct {
    EmailAddress string `json:"emailAddress"`
}

type CnU8InvitationAccepted struct{}

type CnU8InvitationRevoked struct{}

type CnU8InvitationExpired struct{}

func registerCnU8(registry *chronicle.Registry) error {
    invitationSent, err := chronicle.RegisterEvent[CnU8InvitationSent](registry, events.WithID("cn-u8-invitation-sent"))
    if err != nil {
        return err
    }
    invitationAccepted, err := chronicle.RegisterEvent[CnU8InvitationAccepted](registry, events.WithID("cn-u8-invitation-accepted"))
    if err != nil {
        return err
    }
    invitationRevoked, err := chronicle.RegisterEvent[CnU8InvitationRevoked](registry, events.WithID("cn-u8-invitation-revoked"))
    if err != nil {
        return err
    }
    invitationExpired, err := chronicle.RegisterEvent[CnU8InvitationExpired](registry, events.WithID("cn-u8-invitation-expired"))
    if err != nil {
        return err
    }
    definition, err := constraints.UniqueValues("UniqueInvitedAddress").
        On(invitationSent.Descriptor(), "emailAddress").
        RemovedWith(invitationAccepted.Descriptor(), invitationRevoked.Descriptor(), invitationExpired.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

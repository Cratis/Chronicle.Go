```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type RmrDepAccount struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

type RmrDepAccountAuditLog interface {
    Record(accountID string, sequenceNumber events.SequenceNumber)
}

type RmrDepAccountNotifications interface {
    Notify(accountID string)
}

type RmrDepAccountAuditor struct {
    notifications RmrDepAccountNotifications
}

// Remaining parameters are the event context or services resolved by the client.
func (a *RmrDepAccountAuditor) Modified(account RmrDepAccount, ec events.Context, audit RmrDepAccountAuditLog) {
    audit.Record(account.ID, ec.SequenceNumber)
    a.notifications.Notify(account.ID)
}

func registerRmrDepAccountAuditor(registry *chronicle.Registry, model readmodels.Model[RmrDepAccount], notifications RmrDepAccountNotifications) error {
    return chronicle.RegisterReadModelReactor[*RmrDepAccountAuditor](registry, model, func() *RmrDepAccountAuditor { return &RmrDepAccountAuditor{notifications: notifications} })
}
```

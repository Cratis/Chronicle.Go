```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "fmt"
)

type RgHAccountClosed struct {
    AccountID string `json:"accountId"`
}

type RgHAuditReactor struct{}

func (*RgHAuditReactor) AccountClosed(event RgHAccountClosed, ec events.Context) {
    // Record who and when from the event context.
    fmt.Println(event.AccountID, ec.Occurred, ec.SourceID)
}

func registerRgHAuditReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgHAccountClosed](registry, events.WithID("rg-h-account-closed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgHAuditReactor](registry, func() *RgHAuditReactor { return &RgHAuditReactor{} })
}
```

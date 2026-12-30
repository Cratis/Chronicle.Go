```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type RmrFlagAccountFlagged struct {
    AccountID string `json:"accountId"`
}

type RmrFlagAccount struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

type RmrFlagAccountReviewer struct{}

// A returned event is appended against the changed key.
func (*RmrFlagAccountReviewer) Modified(account RmrFlagAccount) RmrFlagAccountFlagged {
    return RmrFlagAccountFlagged{AccountID: account.ID}
}

func registerRmrFlagAccountReviewer(registry *chronicle.Registry, model readmodels.Model[RmrFlagAccount]) error {
    if _, err := chronicle.RegisterEvent[RmrFlagAccountFlagged](registry, events.WithID("rmr-flag-account-flagged")); err != nil {
        return err
    }
    return chronicle.RegisterReadModelReactor[*RmrFlagAccountReviewer](registry, model, func() *RmrFlagAccountReviewer { return &RmrFlagAccountReviewer{} })
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type ReleasingPiiAllSupportTicket struct {
    ID            string `json:"id" chronicle:"key"`
    CustomerID    string `json:"customerId" chronicle:"subject"`
    RequesterName string `json:"requesterName" chronicle:"pii"`
}

func releaseAll(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ReleasingPiiAllSupportTicket], tickets []ReleasingPiiAllSupportTicket) ([]ReleasingPiiAllSupportTicket, error) {
    return readmodels.For(store.ReadModels(), model).ReleaseMany(ctx, tickets)
}
```

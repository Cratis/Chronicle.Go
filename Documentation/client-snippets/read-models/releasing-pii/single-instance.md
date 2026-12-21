```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type ReleasingPiiSingleSupportTicket struct {
    ID            string `json:"id" chronicle:"key"`
    CustomerID    string `json:"customerId" chronicle:"subject"`
    RequesterName string `json:"requesterName" chronicle:"pii"`
}

func release(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ReleasingPiiSingleSupportTicket], ticket ReleasingPiiSingleSupportTicket) (ReleasingPiiSingleSupportTicket, error) {
    return readmodels.For(store.ReadModels(), model).Release(ctx, ticket)
}
```

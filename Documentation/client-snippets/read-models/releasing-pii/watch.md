```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type ReleasingPiiWatchSupportTicket struct {
    ID            string `json:"id" chronicle:"key"`
    CustomerID    string `json:"customerId" chronicle:"subject"`
    RequesterName string `json:"requesterName" chronicle:"pii"`
}

func watchAndRelease(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ReleasingPiiWatchSupportTicket]) error {
    reader := readmodels.For(store.ReadModels(), model)
    subscription, err := reader.Watch(ctx)
    if err != nil {
        return err
    }
    defer subscription.Close()
    for change, err := range subscription.Values() {
        if err != nil {
            return err
        }
        if change.Type == readmodels.Removed || !change.HasValue {
            continue
        }
        ticket, err := reader.Release(ctx, change.Value)
        if err != nil {
            return err
        }
        fmt.Printf("%s: %s\n", change.Key, ticket.RequesterName)
    }
    return nil
}
```

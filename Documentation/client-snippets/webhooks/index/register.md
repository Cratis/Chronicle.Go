```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "os"
    "github.com/cratis/chronicle.go/webhooks"
)

type WebhooksIndexAccountOpened struct {
    OwnerName string `json:"ownerName"`
}

func registerWebhook(ctx context.Context, store *chronicle.EventStore, accountOpened events.Type[WebhooksIndexAccountOpened]) error {
    return store.Webhooks().Register(ctx, "account-events", "https://example.com/chronicle/webhooks",
        webhooks.WithEventTypes(accountOpened.Ref()),
        webhooks.WithHeader("x-source", "my-app"),
        webhooks.WithBearerToken(os.Getenv("WEBHOOK_TOKEN")))
}
```

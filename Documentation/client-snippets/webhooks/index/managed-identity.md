```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "os"
    "github.com/cratis/chronicle.go/webhooks"
)

type WebhooksIndexManagedIdentityAccountOpened struct {
    OwnerName string `json:"ownerName"`
}

// The Go client authenticates a webhook with basic auth, a bearer token or OAuth client credentials.
func registerOAuthWebhook(ctx context.Context, store *chronicle.EventStore, accountOpened events.Type[WebhooksIndexManagedIdentityAccountOpened]) error {
    return store.Webhooks().Register(ctx, "account-events-oauth", "https://example.com/chronicle/webhooks",
        webhooks.WithEventTypes(accountOpened.Ref()),
        webhooks.WithOAuth("https://login.example.com/tenant", "chronicle-client", os.Getenv("WEBHOOK_CLIENT_SECRET")))
}
```

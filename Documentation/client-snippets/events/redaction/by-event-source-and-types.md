```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type RedactionPersonalDetailsRecorded struct {
    Name                 string `json:"name"`
    SocialSecurityNumber string `json:"socialSecurityNumber"`
}

type RedactionAddressChanged struct {
    Street string `json:"street"`
    City   string `json:"city"`
}

func redactPersonalData(ctx context.Context, store *chronicle.EventStore, eventSourceID events.SourceID, details events.Type[RedactionPersonalDetailsRecorded], address events.Type[RedactionAddressChanged]) error {
    return store.EventLog().RedactForEventSource(ctx, eventSourceID, "PII erasure", details.Ref().ID, address.Ref().ID)
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

// Event tags are static labels attached when the event type is registered.
func registerTaggingByCommunicationChannel(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[TaggingByCommunicationChannelExample](registry, events.WithID("tagging-by-communication-channel-example"),
        events.WithTags("Email", "SMS", "Push", "Webhook"))
    return err
}

type TaggingByCommunicationChannelExample struct{}
```

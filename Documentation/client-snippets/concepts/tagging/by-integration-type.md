```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

// Event tags are static labels attached when the event type is registered.
func registerTaggingByIntegrationType(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[TaggingByIntegrationTypeExample](registry, events.WithID("tagging-by-integration-type-example"),
        events.WithTags("Notifications", "ExternalAPI", "MessageQueue", "FileSystem"))
    return err
}

type TaggingByIntegrationTypeExample struct{}
```

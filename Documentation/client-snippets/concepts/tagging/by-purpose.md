```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

// Event tags are static labels attached when the event type is registered.
func registerTaggingByPurpose(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[TaggingByPurposeExample](registry, events.WithID("tagging-by-purpose-example"),
        events.WithTags("Analytics", "Reporting", "Integration", "Alerting", "Monitoring", "Automation"))
    return err
}

type TaggingByPurposeExample struct{}
```

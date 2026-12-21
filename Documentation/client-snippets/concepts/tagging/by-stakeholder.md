```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

// Event tags are static labels attached when the event type is registered.
func registerTaggingByStakeholder(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[TaggingByStakeholderExample](registry, events.WithID("tagging-by-stakeholder-example"),
        events.WithTags("Customer", "Operations", "Finance", "Support", "Executive"))
    return err
}

type TaggingByStakeholderExample struct{}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

// Event tags are static labels attached when the event type is registered.
func registerTaggingByDomain(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[TaggingByDomainExample](registry, events.WithID("tagging-by-domain-example"),
        events.WithTags("Sales", "Inventory", "Customer", "Shipping"))
    return err
}

type TaggingByDomainExample struct{}
```

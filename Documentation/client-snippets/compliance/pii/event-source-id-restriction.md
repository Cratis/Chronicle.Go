```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

// Never classify events.SourceID: a protected identifier would make the event source itself unreadable.
// Use an opaque surrogate as the event source and put the personal value in a classified property.
type RestrictionPersonRegistered struct {
    Owner string `json:"owner" chronicle:"subject"`
    Name  string `json:"name" chronicle:"pii"`
}

func registerRestrictionPersonRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[RestrictionPersonRegistered](registry, events.WithID("restriction-person-registered"))
    return err
}
```

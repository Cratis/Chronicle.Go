```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type NestedSliceCreated struct {
    Name string `json:"name"`
}

type NestedCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NestedCommandCleared struct{}

func registerNestedEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[NestedSliceCreated](registry, events.WithID("nested-slice-created")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[NestedCommandSet](registry, events.WithID("nested-command-set")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[NestedCommandCleared](registry, events.WithID("nested-command-cleared"))
    return err
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecNRUserAction struct {
    UserID     string `json:"userId"`
    ActionType string `json:"actionType"`
    Details    string `json:"details"`
}

type DecNRSystemEvent struct {
    ComponentName string `json:"componentName"`
    EventType     string `json:"eventType"`
    Data          string `json:"data"`
}

func registerNotRewindableEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[DecNRUserAction](registry, events.WithID("dec-nr-user-action")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[DecNRSystemEvent](registry, events.WithID("dec-nr-system-event"))
    return err
}
```

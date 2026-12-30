```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type RedactionPersonRegistered struct {
    Name string `json:"name"`
}

func registerRedactionReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RedactionPersonRegistered](registry, events.WithID("redaction-person-registered")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[events.EventRedacted](registry, events.WithID(events.RedactedTypeID)); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "redaction-person-reactor", []reactors.Handler{
        // Handle the original event.
        reactors.On(func(ctx context.Context, event RedactionPersonRegistered) error { return nil }),
        // Called only when a RedactionPersonRegistered event (a type this reactor handles) is redacted.
        // event.OriginalEventType identifies it. Use this to undo any side effects produced by the original event.
        reactors.On(func(ctx context.Context, event events.EventRedacted) error { return nil }),
    })
}
```

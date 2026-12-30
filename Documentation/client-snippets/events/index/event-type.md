```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type EventsIndexEmployeeRegistered struct {
    FirstName string `json:"firstName"`
    LastName  string `json:"lastName"`
}

func registerEmployeeRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[EventsIndexEmployeeRegistered](registry, events.WithID("events-index-employee-registered"))
    return err
}
```

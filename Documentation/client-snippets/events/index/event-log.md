```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type EventsIndexEmployeeRegistered struct {
    FirstName string `json:"firstName"`
    LastName  string `json:"lastName"`
}

func registerEmployee(ctx context.Context, store *chronicle.EventStore, employeeID events.SourceID, firstName, lastName string) error {
    _, err := store.EventLog().Append(ctx, employeeID, EventsIndexEmployeeRegistered{FirstName: firstName, LastName: lastName})
    return err
}
```

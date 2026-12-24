```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
)

type DecECUserActivity struct {
    ID           string    `json:"id" chronicle:"key"`
    UserID       string    `json:"userId"`
    LastLogin    time.Time `json:"lastLogin"`
    LastActivity time.Time `json:"lastActivity"`
}

type DecECAuditEntry struct {
    ID            string    `json:"id" chronicle:"key"`
    EventID       uint64    `json:"eventId"`
    OccurredAt    time.Time `json:"occurredAt"`
    CorrelationID string    `json:"correlationId"`
    ActionType    string    `json:"actionType"`
    UserID        string    `json:"userId"`
}

func registerEventContextModels(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterReadModel[DecECUserActivity](registry); err != nil {
        return err
    }
    _, err := chronicle.RegisterReadModel[DecECAuditEntry](registry)
    return err
}
```

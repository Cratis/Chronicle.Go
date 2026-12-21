```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
)

type DecECUserActivity struct {
    ID           string    `json:"id" chronicle:"key"`
    UserID       string    `json:"userID"`
    LastLogin    time.Time `json:"lastLogin"`
    LastActivity time.Time `json:"lastActivity"`
}

type DecECAuditEntry struct {
    ID            string    `json:"id" chronicle:"key"`
    EventID       uint64    `json:"eventID"`
    OccurredAt    time.Time `json:"occurredAt"`
    CorrelationID string    `json:"correlationID"`
    ActionType    string    `json:"actionType"`
    UserID        string    `json:"userID"`
}

func registerEventContextModels(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterReadModel[DecECUserActivity](registry); err != nil {
        return err
    }
    _, err := chronicle.RegisterReadModel[DecECAuditEntry](registry)
    return err
}
```

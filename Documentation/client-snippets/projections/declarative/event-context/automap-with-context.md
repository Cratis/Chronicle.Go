```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecECUserAction struct {
    UserID     string `json:"userID"`
    ActionType string `json:"actionType"`
}

type DecECAuditEntry struct {
    ID            string    `json:"id" chronicle:"key"`
    EventID       uint64    `json:"eventID"`
    OccurredAt    time.Time `json:"occurredAt"`
    CorrelationID string    `json:"correlationID"`
    ActionType    string    `json:"actionType"`
    UserID        string    `json:"userID"`
}

func decECAuditEntry(
    model readmodels.Model[DecECAuditEntry],
    userAction events.Type[DecECUserAction],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("event-context-automap-with-context", model)
    projections.From(builder, userAction, func(from *projections.FromBuilder[DecECAuditEntry, DecECUserAction]) {
        projections.Context(from, projections.Path[DecECAuditEntry, uint64]("eventId"), "sequenceNumber")
        projections.Context(from, projections.Path[DecECAuditEntry, time.Time]("occurredAt"), "occurred")
        projections.Context(from, projections.Path[DecECAuditEntry, string]("correlationId"), "correlationId")
    })
    return builder.Build()
}
```

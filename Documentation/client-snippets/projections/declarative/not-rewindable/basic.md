```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecNRBUserAction struct {
    UserID     string `json:"userId"`
    ActionType string `json:"actionType"`
    Details    string `json:"details"`
}

type DecNRBAuditLogEntry struct {
    ID             string    `json:"id" chronicle:"key"`
    UserID         string    `json:"userId"`
    Action         string    `json:"action"`
    Details        string    `json:"details"`
    OccurredAt     time.Time `json:"occurredAt"`
    ProcessedAt    time.Time `json:"processedAt"`
    SequenceNumber int64     `json:"sequenceNumber"`
}

func decNRBAuditLogEntry(
    model readmodels.Model[DecNRBAuditLogEntry],
    userAction events.Type[DecNRBUserAction],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("not-rewindable-basic", model,
        projections.NotRewindable())
    projections.Every(builder, func(every *projections.EveryBuilder[DecNRBAuditLogEntry]) {
        projections.EveryContext(every, projections.Path[DecNRBAuditLogEntry, time.Time]("processedAt"), "occurred")
    })
    projections.From(builder, userAction, func(from *projections.FromBuilder[DecNRBAuditLogEntry, DecNRBUserAction]) {
        projections.Context(from, projections.Path[DecNRBAuditLogEntry, time.Time]("occurredAt"), "occurred")
    })
    return builder.Build()
}
```

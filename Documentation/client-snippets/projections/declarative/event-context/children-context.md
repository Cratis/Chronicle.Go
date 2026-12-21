```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecECActivityPerformed struct {
    ActivityID   string `json:"activityID"`
    ActivityType string `json:"activityType"`
}

type DecECActivityLogEntry struct {
    ActivityID     string    `json:"activityID"`
    Timestamp      time.Time `json:"timestamp"`
    SequenceNumber uint64    `json:"sequenceNumber"`
}

type DecECUserWithActivityLog struct {
    ID          string                  `json:"id" chronicle:"key"`
    ActivityLog []DecECActivityLogEntry `json:"activityLog"`
}

func decECUserWithActivityLog(model readmodels.Model[DecECUserWithActivityLog], performed events.Type[DecECActivityPerformed]) (projections.Declaration, error) {
    builder := projections.NewBuilder("event-context-children", model)
    projections.Children(builder, projections.Path[DecECUserWithActivityLog, []DecECActivityLogEntry]("activityLog"), func(log *projections.Builder[DecECActivityLogEntry]) {
        projections.From(log, performed, func(from *projections.FromBuilder[DecECActivityLogEntry, DecECActivityPerformed]) {
            projections.Context(from, projections.Path[DecECActivityLogEntry, time.Time]("timestamp"), "occurred")
            projections.Context(from, projections.Path[DecECActivityLogEntry, uint64]("sequenceNumber"), "sequenceNumber")
        }, projections.UsingKey(projections.Path[DecECActivityPerformed, string]("activityId")))
    }, projections.IdentifiedBy(projections.Path[DecECActivityLogEntry, string]("activityId")))
    return builder.Build()
}
```

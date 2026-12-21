```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecECUserActionForKey struct {
    UserID     string `json:"userID"`
    ActionType string `json:"actionType"`
}

type DecECEventLogKey struct {
    Date           time.Time `json:"date"`
    SequenceNumber uint64    `json:"sequenceNumber"`
}

type DecECEventLogEntry struct {
    ID         string `json:"id" chronicle:"key"`
    ActionType string `json:"actionType"`
    UserID     string `json:"userID"`
}

func decECEventLogEntry(model readmodels.Model[DecECEventLogEntry], action events.Type[DecECUserActionForKey]) (projections.Declaration, error) {
    builder := projections.NewBuilder("event-context-composite-key", model)
    projections.From(builder, action, nil, projections.UsingCompositeKey(func(key *projections.CompositeKeyBuilder[DecECEventLogKey, DecECUserActionForKey]) {
        projections.KeyPartFromContext(key, projections.Path[DecECEventLogKey, time.Time]("date"), "occurred")
        projections.KeyPartFromContext(key, projections.Path[DecECEventLogKey, uint64]("sequenceNumber"), "sequenceNumber")
    }))
    return builder.Build()
}
```

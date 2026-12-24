```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type CompositeUserAction struct {
    UserID  string `json:"userId"`
    Action  string `json:"action"`
    Details string `json:"details"`
}

type AuditEntryKey struct {
    UserID    string    `json:"userId"`
    Timestamp time.Time `json:"timestamp"`
}

type AuditEntryWithCompositeKey struct {
    ID      string `json:"id" chronicle:"key"`
    Action  string `json:"action"`
    Details string `json:"details"`
}

func auditEntryProjection(model readmodels.Model[AuditEntryWithCompositeKey], action events.Type[CompositeUserAction]) (projections.Declaration, error) {
    builder := projections.NewBuilder("audit-entry", model)
    projections.From(builder, action, nil, projections.UsingCompositeKey(func(key *projections.CompositeKeyBuilder[AuditEntryKey, CompositeUserAction]) {
        projections.KeyPart(key, projections.Path[AuditEntryKey, string]("userId"), projections.Path[CompositeUserAction, string]("userId"))
        projections.KeyPartFromContext(key, projections.Path[AuditEntryKey, time.Time]("timestamp"), "occurred")
    }))
    return builder.Build()
}
```

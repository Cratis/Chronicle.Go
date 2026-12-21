```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecNRAuditUserLoginAttempt struct {
    UserID    string `json:"userID"`
    Succeeded bool   `json:"succeeded"`
}

type DecNRAuditPermissionChange struct {
    UserID     string `json:"userID"`
    Permission string `json:"permission"`
}

type DecNRAuditSecurityAuditEntry struct {
    ID             string    `json:"id" chronicle:"key"`
    AuditedAt      time.Time `json:"auditedAt"`
    SequenceNumber int64     `json:"sequenceNumber"`
}

func decNRAuditSecurityAuditEntry(
    model readmodels.Model[DecNRAuditSecurityAuditEntry],
    userLoginAttempt events.Type[DecNRAuditUserLoginAttempt],
    permissionChange events.Type[DecNRAuditPermissionChange],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("not-rewindable-audit-use-case", model,
        projections.NotRewindable())
    projections.Every(builder, func(every *projections.EveryBuilder[DecNRAuditSecurityAuditEntry]) {
        projections.EveryContext(every, projections.Path[DecNRAuditSecurityAuditEntry, time.Time]("auditedAt"), "occurred")
        projections.EveryContext(every, projections.Path[DecNRAuditSecurityAuditEntry, int64]("sequenceNumber"), "sequenceNumber")
    })
    projections.From(builder, userLoginAttempt, nil)
    projections.From(builder, permissionChange, nil)
    return builder.Build()
}
```

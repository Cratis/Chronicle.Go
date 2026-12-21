```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecNRAuditLogEntry struct {
    ID             string    `json:"id" chronicle:"key"`
    UserID         string    `json:"userId"`
    Action         string    `json:"action"`
    Details        string    `json:"details"`
    OccurredAt     time.Time `json:"occurredAt"`
    ProcessedAt    time.Time `json:"processedAt"`
    SequenceNumber int64     `json:"sequenceNumber"`
}

func registerDecNRAuditLogEntry(registry *chronicle.Registry) (readmodels.Model[DecNRAuditLogEntry], error) {
    return chronicle.RegisterReadModel[DecNRAuditLogEntry](registry)
}
```

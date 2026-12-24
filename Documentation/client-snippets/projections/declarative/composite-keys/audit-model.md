```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type AuditEntryKey struct {
    UserID    string    `json:"userId"`
    Timestamp time.Time `json:"timestamp"`
}

type AuditEntryWithCompositeKey struct {
    ID      string `json:"id" chronicle:"key"`
    Action  string `json:"action"`
    Details string `json:"details"`
}

func registerAuditEntry(registry *chronicle.Registry) (readmodels.Model[AuditEntryWithCompositeKey], error) {
    return chronicle.RegisterReadModel[AuditEntryWithCompositeKey](registry)
}
```

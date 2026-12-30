```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ComplianceClientEmployeeRegistered struct {
    FirstName  string    `json:"firstName" chronicle:"pii"`
    LastName   string    `json:"lastName" chronicle:"pii"`
    Department string    `json:"department"`
    StartDate  time.Time `json:"startDate"`
}

func registerComplianceClientEmployeeRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[ComplianceClientEmployeeRegistered](registry, events.WithID("compliance-client-employee-registered"))
    return err
}
```

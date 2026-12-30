```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type ComplianceClientPersonName string

type ComplianceClientConceptEmployeeRegistered struct {
    Name ComplianceClientPersonName `json:"name"`
}

// Classify the type once; every property of this type in any registered event is protected.
func registerComplianceClientConceptEmployeeRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[ComplianceClientConceptEmployeeRegistered](registry, events.WithID("compliance-client-concept-employee-registered"),
        events.WithProtection(compliance.For[ComplianceClientPersonName](compliance.Classification{PII: true})))
    return err
}
```

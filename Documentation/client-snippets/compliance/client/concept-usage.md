```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type ComplianceClientUsagePersonName string

type ComplianceClientEmployeeRegisteredWithConcept struct {
    Name       ComplianceClientUsagePersonName `json:"name"`
    Department string                          `json:"department"`
}

type ComplianceClientEmployeeNameChanged struct {
    NewName ComplianceClientUsagePersonName `json:"newName"`
}

// Classify the type once; every property of this type in any registered event is protected.
func registerComplianceClientEmployeeRegisteredWithConcept(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[ComplianceClientEmployeeRegisteredWithConcept](registry, events.WithID("compliance-client-employee-registered-with-concept"),
        events.WithProtection(compliance.For[ComplianceClientUsagePersonName](compliance.Classification{PII: true}))); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[ComplianceClientEmployeeNameChanged](registry, events.WithID("compliance-client-employee-name-changed"),
        events.WithProtection(compliance.For[ComplianceClientUsagePersonName](compliance.Classification{PII: true})))
    return err
}
```

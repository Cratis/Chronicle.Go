```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

// Every value this type holds is personal, so classify the type once.
type PiiAttrDiagnosis struct {
    Condition   string `json:"condition"`
    DiagnosedBy string `json:"diagnosedBy"`
}

// Both Condition and DiagnosedBy are protected wherever a PiiAttrDiagnosis appears.
type PiiAttrPatientRecord struct {
    Name      string           `json:"name"`
    Diagnosis PiiAttrDiagnosis `json:"diagnosis"`
}

func registerPiiAttrPatientRecord(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PiiAttrPatientRecord](registry, events.WithID("pii-attr-patient-record"),
        events.WithProtection(compliance.For[PiiAttrDiagnosis](compliance.Classification{PII: true})))
    return err
}
```

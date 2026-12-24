```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type PiiConceptsNationalIdNumber string

type PiiConceptsNationalIdRecorded struct {
    NationalID PiiConceptsNationalIdNumber `json:"nationalId"`
}

// Classify the type once; every property of this type in any registered event is protected.
func registerPiiConceptsNationalIdRecorded(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PiiConceptsNationalIdRecorded](registry, events.WithID("pii-concepts-national-id-recorded"),
        events.WithProtection(compliance.For[PiiConceptsNationalIdNumber](compliance.Classification{PII: true, Details: "National ID number - sensitive personal identifier"})))
    return err
}
```

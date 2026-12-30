```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type PiiConceptsLegalName string

type PiiConceptsLegalNameRegistered struct {
    LegalName PiiConceptsLegalName `json:"legalName"`
}

// Classify the type once; every property of this type in any registered event is protected.
func registerPiiConceptsLegalNameRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PiiConceptsLegalNameRegistered](registry, events.WithID("pii-concepts-legal-name-registered"),
        events.WithProtection(compliance.For[PiiConceptsLegalName](compliance.Classification{PII: true, Details: "Collected under GDPR Art. 6(1)(b) - necessary for contract performance. Retention: contract duration + 7 years."})))
    return err
}
```

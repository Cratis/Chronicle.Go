```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type PiiConceptsPersonName string

type PiiConceptsPersonRegistered struct {
    Name PiiConceptsPersonName `json:"name"`
}

// Classify the type once; every property of this type in any registered event is protected.
func registerPiiConceptsPersonRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PiiConceptsPersonRegistered](registry, events.WithID("pii-concepts-person-registered"),
        events.WithProtection(compliance.For[PiiConceptsPersonName](compliance.Classification{PII: true})))
    return err
}
```

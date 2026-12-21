```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type PiiAttrConceptPersonName string

type PiiAttrConceptEmployeeRegistered struct {
    Name       PiiAttrConceptPersonName `json:"name"`
    Department string                   `json:"department"`
}

// Classify the type once; every property of this type in any registered event is protected.
func registerPiiAttrConceptEmployeeRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PiiAttrConceptEmployeeRegistered](registry, events.WithID("pii-attr-concept-employee-registered"),
        events.WithProtection(compliance.For[PiiAttrConceptPersonName](compliance.Classification{PII: true})))
    return err
}
```

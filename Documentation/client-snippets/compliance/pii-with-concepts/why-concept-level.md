```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type ComparisonPersonName string

// Property-level: every event repeats the tag.
type ComparisonEmployeeRegistered struct {
    Name       string `json:"name" chronicle:"pii"`
    Department string `json:"department"`
}

type ComparisonEmployeeNameChanged struct {
    NewName string `json:"newName" chronicle:"pii"` // must remember the tag again
}

// Type-level: declare once, apply everywhere automatically.
type ComparisonConceptEmployeeRegistered struct {
    Name       ComparisonPersonName `json:"name"`
    Department string               `json:"department"`
}

type ComparisonConceptEmployeeNameChanged struct {
    NewName ComparisonPersonName `json:"newName"`
}

func registerConceptLevel(registry *chronicle.Registry) error {
    protection := events.WithProtection(compliance.For[ComparisonPersonName](compliance.Classification{PII: true}))
    if _, err := chronicle.RegisterEvent[ComparisonConceptEmployeeRegistered](registry, events.WithID("comparison-concept-employee-registered"), protection); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[ComparisonConceptEmployeeNameChanged](registry, events.WithID("comparison-concept-employee-name-changed"), protection)
    return err
}
```

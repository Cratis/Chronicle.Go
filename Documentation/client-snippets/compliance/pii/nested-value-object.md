```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/compliance"
)

type PiiAttrDateOfBirth string

// The concept sits one level down, inside a value object.
type PiiAttrVerifiedDateOfBirth struct {
    DateOfBirth PiiAttrDateOfBirth `json:"dateOfBirth"`
    VerifiedBy  string             `json:"verifiedBy"`
}

type PiiAttrExpressVerification struct {
    Name        string                     `json:"name"`
    DateOfBirth PiiAttrVerifiedDateOfBirth `json:"dateOfBirth"`
}

func registerPiiAttrExpressVerification(registry *chronicle.Registry) error {
    // Chronicle still finds it: dateOfBirth.dateOfBirth is protected, verifiedBy is not.
    _, err := chronicle.RegisterEvent[PiiAttrExpressVerification](registry, events.WithID("pii-attr-express-verification"),
        events.WithProtection(compliance.For[PiiAttrDateOfBirth](compliance.Classification{PII: true})))
    return err
}
```

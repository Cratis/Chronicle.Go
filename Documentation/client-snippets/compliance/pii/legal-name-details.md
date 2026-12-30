```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type PiiAttrLegalNameRegistered struct {
    LegalName string `json:"legalName" chronicle:"pii;compliance-details(value=\"Full legal name - required for contract identification\")"`
}

func registerPiiAttrLegalNameRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PiiAttrLegalNameRegistered](registry, events.WithID("pii-attr-legal-name-registered"))
    return err
}
```

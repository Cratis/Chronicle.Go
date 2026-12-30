```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type PiiAttrPersonNameRegistered struct {
    Name string `json:"name" chronicle:"pii;compliance-details(value=\"Collected under GDPR Art. 6(1)(b) - necessary for contract performance\")"`
}

func registerPiiAttrPersonNameRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PiiAttrPersonNameRegistered](registry, events.WithID("pii-attr-person-name-registered"))
    return err
}
```

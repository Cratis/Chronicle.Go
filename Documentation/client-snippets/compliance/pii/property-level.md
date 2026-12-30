```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type PiiAttrEmployeeRegistered struct {
    FirstName  string `json:"firstName" chronicle:"pii"`
    LastName   string `json:"lastName" chronicle:"pii"`
    Department string `json:"department"`
}

func registerPiiAttrEmployeeRegistered(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[PiiAttrEmployeeRegistered](registry, events.WithID("pii-attr-employee-registered"))
    return err
}
```

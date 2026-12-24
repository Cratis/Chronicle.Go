```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type MedicalConditionRecorded struct {
    Condition string `json:"condition" chronicle:"pii;compliance-details(value=\"Special category: health\")"`
}

func registerMedicalConditionRecorded(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[MedicalConditionRecorded](registry, events.WithID("medical-condition-recorded"))
    return err
}
```

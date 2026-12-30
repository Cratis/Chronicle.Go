```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU1ProjectCreated struct {
    Name        string `json:"name" chronicle:"unique"`
    Description string `json:"description"`
}

func registerCmU1(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[CmU1ProjectCreated](registry, events.WithID("cm-u1-project-created"))
    return err
}
```

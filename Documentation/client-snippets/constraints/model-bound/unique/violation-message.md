```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU2ProjectCreated struct {
    Name        string `json:"name" chronicle:"unique(message=\"A project with this name already exists.\")"`
    Description string `json:"description"`
}

func registerCmU2(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[CmU2ProjectCreated](registry, events.WithID("cm-u2-project-created"))
    return err
}
```

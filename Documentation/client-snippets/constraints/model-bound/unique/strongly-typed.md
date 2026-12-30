```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CmU4EmailAddress string

type CmU4AuthorRegistered struct {
    Email CmU4EmailAddress `json:"email" chronicle:"unique(name=\"UniqueAuthorEmail\")"`
}

func registerCmU4(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[CmU4AuthorRegistered](registry, events.WithID("cm-u4-author-registered"))
    return err
}
```

```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecSimpleUserCreated struct {
    Name      string    `json:"name"`
    Email     string    `json:"email"`
    CreatedAt time.Time `json:"createdAt"`
}

func registerDecSimpleUserCreated(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[DecSimpleUserCreated](registry, events.WithID("dec-simple-user-created"))
    return err
}
```

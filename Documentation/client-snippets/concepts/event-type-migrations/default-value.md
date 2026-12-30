```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type MigrationsDefaultValueAuthorRegistered struct {
    Name   string `json:"name"`
    Status string `json:"status"`
}

type MigrationsDefaultValueAuthorRegisteredV1 struct {
    Name string `json:"name"`
}

func registerMigrationsDefaultValueAuthorRegistered(registry *chronicle.Registry) error {
    current, err := chronicle.RegisterEvent[MigrationsDefaultValueAuthorRegistered](registry, events.WithID("migrations-default-value-author-registered"), events.WithGeneration(2))
    if err != nil {
        return err
    }
    previous, err := chronicle.RegisterEventGeneration[MigrationsDefaultValueAuthorRegisteredV1](registry, current, 1)
    if err != nil {
        return err
    }
    return chronicle.RegisterEventMigration(registry, current, previous,
        events.Migration[MigrationsDefaultValueAuthorRegistered, MigrationsDefaultValueAuthorRegisteredV1]{
            Upcast: func(b *events.MigrationBuilder[MigrationsDefaultValueAuthorRegistered, MigrationsDefaultValueAuthorRegisteredV1]) {
                b.DefaultValue("Status", "active")
            },
            Downcast: func(b *events.MigrationBuilder[MigrationsDefaultValueAuthorRegisteredV1, MigrationsDefaultValueAuthorRegistered]) {
                // Status does not exist in generation 1: no mapping needed.
            },
        })
}
```

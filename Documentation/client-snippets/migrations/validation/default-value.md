```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type MigrationsValidationAuthorRegistered struct {
    Name   string `json:"name"`
    Status string `json:"status"`
}

type MigrationsValidationAuthorRegisteredV1 struct {
    Name string `json:"name"`
}

func registerMigrationsValidationAuthorRegistered(registry *chronicle.Registry) error {
    current, err := chronicle.RegisterEvent[MigrationsValidationAuthorRegistered](registry, events.WithID("validation-author-registered"), events.WithGeneration(2))
    if err != nil {
        return err
    }
    previous, err := chronicle.RegisterEventGeneration[MigrationsValidationAuthorRegisteredV1](registry, current, 1)
    if err != nil {
        return err
    }
    return chronicle.RegisterEventMigration(registry, current, previous,
        events.Migration[MigrationsValidationAuthorRegistered, MigrationsValidationAuthorRegisteredV1]{
            // Name is unchanged between generations, so no operation is needed for it.
            Upcast: func(b *events.MigrationBuilder[MigrationsValidationAuthorRegistered, MigrationsValidationAuthorRegisteredV1]) {
                b.DefaultValue("Status", "active")
            },
            // Status does not exist in generation 1: no mapping needed.
            Downcast: func(b *events.MigrationBuilder[MigrationsValidationAuthorRegisteredV1, MigrationsValidationAuthorRegistered]) {},
        })
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type MigrationsCombinePersonRegistered struct {
    FullName string `json:"fullName"`
}

type MigrationsCombinePersonRegisteredV1 struct {
    FirstName string `json:"firstName"`
    LastName  string `json:"lastName"`
}

func registerMigrationsCombinePersonRegistered(registry *chronicle.Registry) error {
    current, err := chronicle.RegisterEvent[MigrationsCombinePersonRegistered](registry, events.WithID("migrations-combine-person-registered"), events.WithGeneration(2))
    if err != nil {
        return err
    }
    previous, err := chronicle.RegisterEventGeneration[MigrationsCombinePersonRegisteredV1](registry, current, 1)
    if err != nil {
        return err
    }
    return chronicle.RegisterEventMigration(registry, current, previous,
        events.Migration[MigrationsCombinePersonRegistered, MigrationsCombinePersonRegisteredV1]{
            Upcast: func(b *events.MigrationBuilder[MigrationsCombinePersonRegistered, MigrationsCombinePersonRegisteredV1]) {
                b.Combine("FullName", " ", "FirstName", "LastName")
            },
            Downcast: func(b *events.MigrationBuilder[MigrationsCombinePersonRegisteredV1, MigrationsCombinePersonRegistered]) {
                b.Split("FirstName", "FullName", " ", 0).
                    Split("LastName", "FullName", " ", 1)
            },
        })
}
```

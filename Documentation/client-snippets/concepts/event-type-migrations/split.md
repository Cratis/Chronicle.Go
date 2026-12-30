```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type MigrationsSplitPersonRegistered struct {
    FirstName string `json:"firstName"`
    LastName  string `json:"lastName"`
}

type MigrationsSplitPersonRegisteredV1 struct {
    FullName string `json:"fullName"`
}

func registerMigrationsSplitPersonRegistered(registry *chronicle.Registry) error {
    current, err := chronicle.RegisterEvent[MigrationsSplitPersonRegistered](registry, events.WithID("migrations-split-person-registered"), events.WithGeneration(2))
    if err != nil {
        return err
    }
    previous, err := chronicle.RegisterEventGeneration[MigrationsSplitPersonRegisteredV1](registry, current, 1)
    if err != nil {
        return err
    }
    return chronicle.RegisterEventMigration(registry, current, previous,
        events.Migration[MigrationsSplitPersonRegistered, MigrationsSplitPersonRegisteredV1]{
            Upcast: func(b *events.MigrationBuilder[MigrationsSplitPersonRegistered, MigrationsSplitPersonRegisteredV1]) {
                b.Split("FirstName", "FullName", " ", 0).
                    Split("LastName", "FullName", " ", 1)
            },
            Downcast: func(b *events.MigrationBuilder[MigrationsSplitPersonRegisteredV1, MigrationsSplitPersonRegistered]) {
                b.Combine("FullName", " ", "FirstName", "LastName")
            },
        })
}
```

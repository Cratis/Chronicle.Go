```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type MigrationsMapValuesTaskUpdated struct {
    Status int32 `json:"status"`
}

type MigrationsMapValuesTaskUpdatedV1 struct {
    Status int32 `json:"status"`
}

func registerMigrationsMapValuesTaskUpdated(registry *chronicle.Registry) error {
    current, err := chronicle.RegisterEvent[MigrationsMapValuesTaskUpdated](registry, events.WithID("migrations-map-values-task-updated"), events.WithGeneration(2))
    if err != nil {
        return err
    }
    previous, err := chronicle.RegisterEventGeneration[MigrationsMapValuesTaskUpdatedV1](registry, current, 1)
    if err != nil {
        return err
    }
    return chronicle.RegisterEventMigration(registry, current, previous,
        events.Migration[MigrationsMapValuesTaskUpdated, MigrationsMapValuesTaskUpdatedV1]{
            Upcast: func(b *events.MigrationBuilder[MigrationsMapValuesTaskUpdated, MigrationsMapValuesTaskUpdatedV1]) {
                // Same property in both generations; values are translated by the value map below.
                b.RenamedFrom("Status", "Status")
            },
            Downcast: func(b *events.MigrationBuilder[MigrationsMapValuesTaskUpdatedV1, MigrationsMapValuesTaskUpdated]) {
                b.RenamedFrom("Status", "Status")
            },
            MapValues: func(b *events.ValueMapBuilder[MigrationsMapValuesTaskUpdated, MigrationsMapValuesTaskUpdatedV1]) {
                b.For("Status", "Status", events.ValueMapping{From: int32(1), To: int32(10)}, events.ValueMapping{From: int32(2), To: int32(20)})
            },
        })
}
```

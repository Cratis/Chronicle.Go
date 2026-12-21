```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type MigrationsRenamePaymentProcessed struct {
    Amount float64 `json:"amount"`
}

type MigrationsRenamePaymentProcessedV1 struct {
    OldAmount float64 `json:"oldAmount"`
}

func registerMigrationsRenamePaymentProcessed(registry *chronicle.Registry) error {
    current, err := chronicle.RegisterEvent[MigrationsRenamePaymentProcessed](registry, events.WithID("migrations-rename-payment-processed"), events.WithGeneration(2))
    if err != nil {
        return err
    }
    previous, err := chronicle.RegisterEventGeneration[MigrationsRenamePaymentProcessedV1](registry, current, 1)
    if err != nil {
        return err
    }
    return chronicle.RegisterEventMigration(registry, current, previous,
        events.Migration[MigrationsRenamePaymentProcessed, MigrationsRenamePaymentProcessedV1]{
            Upcast: func(b *events.MigrationBuilder[MigrationsRenamePaymentProcessed, MigrationsRenamePaymentProcessedV1]) {
                b.RenamedFrom("Amount", "OldAmount")
            },
            Downcast: func(b *events.MigrationBuilder[MigrationsRenamePaymentProcessedV1, MigrationsRenamePaymentProcessed]) {
                b.RenamedFrom("OldAmount", "Amount")
            },
        })
}
```

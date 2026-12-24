```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type MigrationsDefiningOrderPlaced struct {
    CustomerName string `json:"customerName"`
}

type MigrationsDefiningOrderPlacedV1 struct {
    Customer string `json:"customer"`
}

func registerMigrationsDefiningOrderPlaced(registry *chronicle.Registry) error {
    current, err := chronicle.RegisterEvent[MigrationsDefiningOrderPlaced](registry, events.WithID("migrations-defining-order-placed"), events.WithGeneration(2))
    if err != nil {
        return err
    }
    previous, err := chronicle.RegisterEventGeneration[MigrationsDefiningOrderPlacedV1](registry, current, 1)
    if err != nil {
        return err
    }
    // A migration pairs a generation with its predecessor: an Upcast reads old events, a Downcast writes them back.
    return chronicle.RegisterEventMigration(registry, current, previous,
        events.Migration[MigrationsDefiningOrderPlaced, MigrationsDefiningOrderPlacedV1]{
            Upcast: func(b *events.MigrationBuilder[MigrationsDefiningOrderPlaced, MigrationsDefiningOrderPlacedV1]) {
                b.RenamedFrom("CustomerName", "Customer")
            },
            Downcast: func(b *events.MigrationBuilder[MigrationsDefiningOrderPlacedV1, MigrationsDefiningOrderPlaced]) {
                b.RenamedFrom("Customer", "CustomerName")
            },
        })
}
```

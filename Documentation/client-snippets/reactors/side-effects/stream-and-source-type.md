```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type SeJBookReserved struct {
    Isbn string `json:"isbn"`
}

type SeJStockDecreased struct {
    Isbn     string `json:"isbn"`
    Quantity int32  `json:"quantity"`
}

type SeJWarehouseMetadataReactor struct{}

func (*SeJWarehouseMetadataReactor) BookReserved(event SeJBookReserved) SeJStockDecreased {
    return SeJStockDecreased{Isbn: event.Isbn, Quantity: 1}
}

func registerSeJWarehouseMetadataReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SeJBookReserved](registry, events.WithID("se-j-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeJStockDecreased](registry, events.WithID("se-j-stock-decreased")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SeJWarehouseMetadataReactor](registry, func() *SeJWarehouseMetadataReactor { return &SeJWarehouseMetadataReactor{} },
        reactors.OnceOnly("BookReserved"),
        reactors.WithEventStreamType("warehouse"),
        reactors.WithEventSourceType("product"))
}
```

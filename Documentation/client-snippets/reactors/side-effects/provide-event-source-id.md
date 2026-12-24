```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type SeGBookReserved struct {
    Isbn string `json:"isbn"`
}

type SeGStockDecreased struct {
    Isbn     string `json:"isbn"`
    Quantity int32  `json:"quantity"`
}

type SeGWarehouseEventSourceReactor struct {
    warehouseID string
}

// GetEventSourceID overrides the source for a bare returned event.
func (r *SeGWarehouseEventSourceReactor) GetEventSourceID() events.SourceID { return events.SourceID(r.warehouseID) }

func (*SeGWarehouseEventSourceReactor) BookReserved(event SeGBookReserved) SeGStockDecreased {
    return SeGStockDecreased{Isbn: event.Isbn, Quantity: 1}
}

func registerSeGWarehouseEventSourceReactor(registry *chronicle.Registry, warehouseID string) error {
    if _, err := chronicle.RegisterEvent[SeGBookReserved](registry, events.WithID("se-g-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeGStockDecreased](registry, events.WithID("se-g-stock-decreased")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SeGWarehouseEventSourceReactor](registry, func() *SeGWarehouseEventSourceReactor { return &SeGWarehouseEventSourceReactor{warehouseID: warehouseID} },
        reactors.OnceOnly("BookReserved"))
}
```

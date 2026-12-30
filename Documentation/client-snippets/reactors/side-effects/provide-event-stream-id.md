```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SeHBookReserved struct {
    Isbn string `json:"isbn"`
}

type SeHStockDecreased struct {
    Isbn     string `json:"isbn"`
    Quantity int32  `json:"quantity"`
}

type SeHTenantReactor struct {
    tenantID string
}

// GetEventStreamID overrides the stream id for bare returned events.
func (r *SeHTenantReactor) GetEventStreamID() events.StreamID { return events.StreamID(r.tenantID) }

func (*SeHTenantReactor) BookReserved(event SeHBookReserved) SeHStockDecreased {
    return SeHStockDecreased{Isbn: event.Isbn, Quantity: 1}
}

func registerSeHTenantReactor(registry *chronicle.Registry, tenantID string) error {
    if _, err := chronicle.RegisterEvent[SeHBookReserved](registry, events.WithID("se-h-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeHStockDecreased](registry, events.WithID("se-h-stock-decreased")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SeHTenantReactor](registry, func() *SeHTenantReactor { return &SeHTenantReactor{tenantID: tenantID} })
}
```

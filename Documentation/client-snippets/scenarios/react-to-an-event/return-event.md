```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type ScenariosReactBookReserved struct {
    Isbn string `json:"isbn"`
}

type ScenariosReactStockDecreased struct {
    Isbn     string `json:"isbn"`
    Quantity int32  `json:"quantity"`
}

type ScenariosReactStockKeeping struct{}

// Returning an event appends it to the event log. Without OnceOnly, a replay of this reactor appends StockDecreased again.
func (*ScenariosReactStockKeeping) BookReserved(event ScenariosReactBookReserved) ScenariosReactStockDecreased {
    return ScenariosReactStockDecreased{Isbn: event.Isbn, Quantity: 1}
}

func registerScenariosReactStockKeeping(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[ScenariosReactBookReserved](registry, events.WithID("scenarios-react-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[ScenariosReactStockDecreased](registry, events.WithID("scenarios-react-stock-decreased")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*ScenariosReactStockKeeping](registry, func() *ScenariosReactStockKeeping { return &ScenariosReactStockKeeping{} },
        reactors.OnceOnly("BookReserved"))
}
```

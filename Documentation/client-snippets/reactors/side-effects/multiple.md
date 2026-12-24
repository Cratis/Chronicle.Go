```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type SeBBookReserved struct {
    Isbn string `json:"isbn"`
}

type SeBStockDecreased struct {
    Isbn     string `json:"isbn"`
    Quantity int32  `json:"quantity"`
}

type SeBStockLow struct {
    Isbn string `json:"isbn"`
}

func registerSeBReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SeBBookReserved](registry, events.WithID("se-b-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeBStockDecreased](registry, events.WithID("se-b-stock-decreased")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeBStockLow](registry, events.WithID("se-b-stock-low")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "inventory", []reactors.Handler{
        reactors.Returning(func(ctx context.Context, event SeBBookReserved) ([]any, error) {
            return []any{SeBStockDecreased{Isbn: event.Isbn, Quantity: 1}, SeBStockLow{Isbn: event.Isbn}}, nil
        }),
    })
}
```

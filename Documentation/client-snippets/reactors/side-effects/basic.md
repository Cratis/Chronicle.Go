```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
)

type SeABookReserved struct {
    Isbn string `json:"isbn"`
}

type SeAStockCheckRequested struct {
    Isbn string `json:"isbn"`
}

type SeAStockDecreased struct {
    Isbn     string `json:"isbn"`
    Quantity int32  `json:"quantity"`
}

func registerSeAReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SeABookReserved](registry, events.WithID("se-a-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeAStockCheckRequested](registry, events.WithID("se-a-stock-check-requested")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeAStockDecreased](registry, events.WithID("se-a-stock-decreased")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "warehouse", []reactors.Handler{
        reactors.Returning(func(ctx context.Context, event SeABookReserved) (SeAStockDecreased, error) {
            return SeAStockDecreased{Isbn: event.Isbn, Quantity: 1}, nil
        }).OnceOnly(),
        reactors.Returning(func(ctx context.Context, event SeAStockCheckRequested) (SeAStockDecreased, error) {
            // Any work that needs the context or I/O happens here before the result is returned.
            if err := ctx.Err(); err != nil {
                return SeAStockDecreased{}, err
            }
            return SeAStockDecreased{Isbn: event.Isbn, Quantity: 1}, nil
        }).OnceOnly(),
    })
}
```

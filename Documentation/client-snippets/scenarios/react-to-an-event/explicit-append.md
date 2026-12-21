```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "fmt"
)

type ScenariosReactExplicitBookReserved struct {
    Isbn string `json:"isbn"`
}

type ScenariosReactExplicitStockDecreased struct {
    Isbn     string `json:"isbn"`
    Quantity int32  `json:"quantity"`
}

type ScenariosReactStockKeepingExplicit struct {
    store *chronicle.EventStore
}

func (r *ScenariosReactStockKeepingExplicit) BookReserved(ctx context.Context, event ScenariosReactExplicitBookReserved, ec events.Context) error {
    result, err := r.store.EventLog().Append(ctx, ec.SourceID, ScenariosReactExplicitStockDecreased{Isbn: event.Isbn, Quantity: 1})
    if err != nil {
        return err
    }
    if err := result.Err(); err != nil {
        // Returning an error fails the reactor partition so the event is retried.
        return fmt.Errorf("stock could not be decreased for ISBN %s: %w", event.Isbn, err)
    }
    return nil
}
```

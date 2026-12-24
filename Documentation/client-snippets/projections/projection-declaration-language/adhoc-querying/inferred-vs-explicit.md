```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

func queryOrderShapes(ctx context.Context, store *chronicle.EventStore) error {
    // Inferred: the schema is derived from the OrderPlaced and OrderShipped event properties.
    if _, err := store.QueryProjection(ctx, `projection Orders
  from OrderPlaced
  from OrderShipped`); err != nil {
        return err
    }

    // Explicit: assuming a read model registered with the identifier MyApp.ReadModels.PdlOrderReadModel.
    _, err := store.QueryProjection(ctx, `projection Orders => MyApp.ReadModels.PdlOrderReadModel
  from OrderPlaced
  from OrderShipped`)
    return err
}
```

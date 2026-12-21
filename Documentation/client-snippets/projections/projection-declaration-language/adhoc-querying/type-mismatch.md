```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/projections"
    "errors"
)

func queryMismatchedTypes(ctx context.Context, store *chronicle.EventStore) error {
    // This declaration fails: OrderPlaced.value is a string, but OrderShipped.value is an int,
    // so the inferred schema has incompatible types.
    _, err := store.QueryProjection(ctx, `projection Bad
  from OrderPlaced
  from OrderShipped`)
    var queryError *projections.QueryError
    if errors.As(err, &queryError) {
        return queryError
    }
    return err
}
```

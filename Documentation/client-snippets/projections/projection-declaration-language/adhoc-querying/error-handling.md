```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/projections"
    "errors"
    "fmt"
)

func queryOrders(ctx context.Context, store *chronicle.EventStore) {
    _, err := store.QueryProjection(ctx, `projection Orders
  from OrderPlaced`)
    var queryError *projections.QueryError
    if errors.As(err, &queryError) {
        fmt.Println(queryError.Error())
    }
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
    "fmt"
)

type EvApSchOrderPlaced struct {
    CustomerID string  `json:"customerId"`
    Total      float64 `json:"total"`
}

func reportSchemaViolations(ctx context.Context, store *chronicle.EventStore, eventSourceID events.SourceID) error {
    result, err := store.EventLog().Append(ctx, eventSourceID, EvApSchOrderPlaced{CustomerID: "customer-1", Total: 42})
    if err != nil {
        return err
    }
    for _, violation := range result.ConstraintViolations {
        if violation.Type == constraints.Schema {
            fmt.Printf("Schema violation at %s: %s\n", violation.Details["path"], violation.Message)
        }
    }
    return nil
}
```

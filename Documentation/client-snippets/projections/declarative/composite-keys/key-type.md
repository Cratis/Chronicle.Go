```go
import (
    chronicle "github.com/cratis/chronicle.go"
)

// The key parts. The read model itself is keyed by one scalar property; the composite key
// correlates each event to it from these named parts.
type CompositeOrderKey struct {
    CustomerID  string `json:"customerId"`
    OrderNumber string `json:"orderNumber"`
}

func registerCompositeOrderKey(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterReadModel[CompositeOrderKeyed](registry)
    return err
}

type CompositeOrderKeyed struct {
    ID string `json:"id" chronicle:"key"`
}
```

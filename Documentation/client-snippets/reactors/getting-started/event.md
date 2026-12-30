```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type ReactorOrderPlaced struct {
    CustomerEmail string  `json:"customerEmail"`
    TotalAmount   float64 `json:"totalAmount"`
}

func registerReactorOrderPlaced(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[ReactorOrderPlaced](registry, events.WithID("reactor-order-placed"))
    return err
}
```

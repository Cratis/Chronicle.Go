```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type CompositeOrderCreated struct {
    CustomerID   string    `json:"customerId"`
    OrderNumber  string    `json:"orderNumber"`
    CustomerName string    `json:"customerName"`
    OrderDate    time.Time `json:"orderDate"`
}

type CompositeOrderShipped struct {
    CustomerID  string    `json:"customerId"`
    OrderNumber string    `json:"orderNumber"`
    ShippedDate time.Time `json:"shippedDate"`
}

type CompositeUserAction struct {
    UserID  string `json:"userId"`
    Action  string `json:"action"`
    Details string `json:"details"`
}

func registerCompositeEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[CompositeOrderCreated](registry, events.WithID("composite-order-created")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[CompositeOrderShipped](registry, events.WithID("composite-order-shipped")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[CompositeUserAction](registry, events.WithID("composite-user-action"))
    return err
}
```

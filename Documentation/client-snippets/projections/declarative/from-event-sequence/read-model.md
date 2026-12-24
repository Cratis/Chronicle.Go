```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecFESOrder struct {
    ID          string     `json:"id" chronicle:"key"`
    OrderNumber string     `json:"orderNumber"`
    CustomerID  string     `json:"customerId"`
    TotalAmount float64    `json:"totalAmount"`
    Status      string     `json:"status"`
    CreatedAt   time.Time  `json:"createdAt"`
    ShippedAt   *time.Time `json:"shippedAt"`
}

func registerDecFESOrder(registry *chronicle.Registry) (readmodels.Model[DecFESOrder], error) {
    return chronicle.RegisterReadModel[DecFESOrder](registry)
}
```

```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type ReducersGettingStartedOrderSummary struct {
    ID          string    `json:"id" chronicle:"key"`
    OrderID     string    `json:"orderId"`
    TotalAmount float64   `json:"totalAmount"`
    ItemCount   int32     `json:"itemCount"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func registerOrderSummary(registry *chronicle.Registry) (readmodels.Model[ReducersGettingStartedOrderSummary], error) {
    return chronicle.RegisterReadModel[ReducersGettingStartedOrderSummary](registry)
}
```

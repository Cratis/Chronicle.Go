```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type CompositeOrder struct {
    ID           string     `json:"id" chronicle:"key"`
    CustomerName string     `json:"customerName"`
    OrderDate    time.Time  `json:"orderDate"`
    ShippedDate  *time.Time `json:"shippedDate"`
}

func registerCompositeOrder(registry *chronicle.Registry) (readmodels.Model[CompositeOrder], error) {
    return chronicle.RegisterReadModel[CompositeOrder](registry)
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type PrFCustomerBehaviorAnalysis struct {
    ID                string          `json:"id" chronicle:"key"`
    UniqueCustomers   int32           `json:"uniqueCustomers"`
    AverageOrderValue float64         `json:"averageOrderValue"`
    OrdersByHour      map[int32]int32 `json:"ordersByHour"`
}

// Passive reads fold the events on demand and leave nothing behind in the sink.
func registerCustomerBehaviorAnalysis(registry *chronicle.Registry) (readmodels.Model[PrFCustomerBehaviorAnalysis], error) {
    return chronicle.RegisterReadModel[PrFCustomerBehaviorAnalysis](registry, readmodels.Passive())
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type ReadModelsIndexingOrder struct {
    ID         string  `json:"id" chronicle:"key"`
    CustomerID string  `json:"customerId" chronicle:"index"`
    Number     string  `json:"number" chronicle:"index"`
    Total      float64 `json:"total"`
}

func registerReadModelsIndexingOrder(registry *chronicle.Registry) (readmodels.Model[ReadModelsIndexingOrder], error) {
    return chronicle.RegisterReadModel[ReadModelsIndexingOrder](registry)
}
```

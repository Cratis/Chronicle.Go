```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type ReadModelsIndexingOrderLine struct {
    ProductID string `json:"productId" chronicle:"index"`
    Quantity  int32  `json:"quantity"`
}

type ReadModelsIndexingOrderWithLines struct {
    ID    string                         `json:"id" chronicle:"key"`
    Lines []ReadModelsIndexingOrderLine `json:"lines"`
}

func registerReadModelsIndexingOrderWithLines(registry *chronicle.Registry) (readmodels.Model[ReadModelsIndexingOrderWithLines], error) {
    return chronicle.RegisterReadModel[ReadModelsIndexingOrderWithLines](registry)
}
```

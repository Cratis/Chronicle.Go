```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DesigningReadModelsLineItem struct {
    ProductName string  `json:"productName"`
    Quantity    int32   `json:"quantity"`
    Price       float64 `json:"price"`
}

// Don't rely on a constructor to normalize this: a read model is deserialized, so a nil Lines
// stays nil. Treat an absent collection as empty when you read it.
type DesigningReadModelsOrderSummary struct {
    ID    string                         `json:"id" chronicle:"key"`
    Lines []DesigningReadModelsLineItem `json:"lines"`
}

func registerDesigningReadModelsOrderSummary(registry *chronicle.Registry) (readmodels.Model[DesigningReadModelsOrderSummary], error) {
    return chronicle.RegisterReadModel[DesigningReadModelsOrderSummary](registry)
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbSrcOrderPlacedWithSourceId struct {
    CustomerName string `json:"customerName"`
}

type MbSrcOrderEventSourceReference struct {
    ID     string `json:"id" chronicle:"key"`
    Source string `json:"source" chronicle:"context(MbSrcOrderPlacedWithSourceId,from=eventSourceId)"`
}

func registerMbSrcOrderEventSourceReference(registry *chronicle.Registry) (readmodels.Model[MbSrcOrderEventSourceReference], error) {
    if _, err := chronicle.RegisterEvent[MbSrcOrderPlacedWithSourceId](registry, events.WithID("mb-src-order-placed-with-source-id")); err != nil {
        return readmodels.Model[MbSrcOrderEventSourceReference]{}, err
    }
    return chronicle.RegisterReadModel[MbSrcOrderEventSourceReference](registry)
}
```

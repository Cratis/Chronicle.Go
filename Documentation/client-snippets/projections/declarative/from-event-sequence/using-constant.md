```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

const orderManagementSequence events.SequenceID = "order-management"

type DecFESConstOrderCreated struct {
    OrderNumber string `json:"orderNumber"`
}

type DecFESConstOrder struct {
    ID          string `json:"id" chronicle:"key"`
    OrderNumber string `json:"orderNumber"`
}

func decFESConstOrder(model readmodels.Model[DecFESConstOrder], created events.Type[DecFESConstOrderCreated]) (projections.Declaration, error) {
    // A constant keeps the sequence identifier consistent wherever it is referenced.
    builder := projections.NewBuilder("from-event-sequence-constant", model, projections.WithEventSequence(orderManagementSequence))
    projections.From(builder, created, nil)
    return builder.Build()
}
```

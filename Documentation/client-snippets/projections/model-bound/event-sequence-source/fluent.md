```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbES3OrderPlaced struct {
    Amount float64 `json:"amount"`
}

type MbES3OrderSummary struct {
    ID          string  `json:"id" chronicle:"key"`
    TotalAmount float64 `json:"totalAmount"`
}

func mbES3OrderSummary(model readmodels.Model[MbES3OrderSummary], placed events.Type[MbES3OrderPlaced]) (projections.Declaration, error) {
    builder := projections.NewBuilder("order-summary", model, projections.WithEventSequence(events.SequenceID("custom-sequence")))
    projections.From(builder, placed, func(from *projections.FromBuilder[MbES3OrderSummary, MbES3OrderPlaced]) {
        projections.Map(from, projections.Path[MbES3OrderSummary, float64]("totalAmount"), projections.Path[MbES3OrderPlaced, float64]("amount"))
    })
    return builder.Build()
}
```

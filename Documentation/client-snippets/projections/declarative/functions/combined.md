```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecFunctionsTransaction struct {
    Amount float64 `json:"amount"`
}

type DecFunctionsTransactionSummary struct {
    ID               string  `json:"id" chronicle:"key"`
    TransactionCount int32   `json:"transactionCount"`
    TotalAmount      float64 `json:"totalAmount"`
    ProcessedEvents  int32   `json:"processedEvents"`
}

func decFunctionsTransactionSummary(
    model readmodels.Model[DecFunctionsTransactionSummary],
    transaction events.Type[DecFunctionsTransaction],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("functions-combined", model)
    projections.From(builder, transaction, func(from *projections.FromBuilder[DecFunctionsTransactionSummary, DecFunctionsTransaction]) {
        projections.Count(from, projections.Path[DecFunctionsTransactionSummary, int32]("transactionCount"))
        projections.Add(from, projections.Path[DecFunctionsTransactionSummary, float64]("totalAmount"), projections.Path[DecFunctionsTransaction, float64]("amount"))
        projections.Increment(from, projections.Path[DecFunctionsTransactionSummary, int32]("processedEvents"))
    })
    return builder.Build()
}
```

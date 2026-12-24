```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type InitialValuesOrderSubmitted struct {
    CustomerName string  `json:"customerName"`
    TotalAmount  float64 `json:"totalAmount"`
}

type InitialValuesOrderSummary struct {
    ID           string    `json:"id" chronicle:"key"`
    CustomerName string    `json:"customerName"`
    Status       string    `json:"status"`
    TotalAmount  float64   `json:"totalAmount"`
    SubmittedAt  time.Time `json:"submittedAt"`
    Notes        string    `json:"notes"`
}

func initialValuesOrderSummary(
    model readmodels.Model[InitialValuesOrderSummary],
    orderSubmitted events.Type[InitialValuesOrderSubmitted],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("initial-values-business-defaults", model,
        projections.WithInitialValues(InitialValuesOrderSummary{Status: "Draft", SubmittedAt: time.Unix(0, 0).UTC(), Notes: "No notes"}))
    projections.From(builder, orderSubmitted, func(from *projections.FromBuilder[InitialValuesOrderSummary, InitialValuesOrderSubmitted]) {
        projections.Value(from, projections.Path[InitialValuesOrderSummary, string]("status"), "Submitted")
        projections.Context(from, projections.Path[InitialValuesOrderSummary, time.Time]("submittedAt"), "occurred")
    })
    return builder.Build()
}
```

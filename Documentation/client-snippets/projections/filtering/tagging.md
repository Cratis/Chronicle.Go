```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type FlTOrderReport struct {
    ID         string `json:"id" chronicle:"key"`
    CustomerID string `json:"customerId"`
}
type FlTOrderPlaced struct {
    CustomerID string `json:"customerId"`
}

// Labels the projection for discoverability. It does not affect which events are received.
func orderReportingProjection(model readmodels.Model[FlTOrderReport], placed events.Type[FlTOrderPlaced]) (projections.Declaration, error) {
    builder := projections.NewBuilder("order-reporting", model, projections.WithLabels("reporting"))
    projections.From(builder, placed, nil, projections.UsingKey(projections.Path[FlTOrderPlaced, string]("customerId")))
    return builder.Build()
}
```

```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ConstantKeyOrderPlaced struct {
    Total float64 `json:"total"`
}

type ConstantKeyGlobalCounter struct {
    ID          string `json:"id" chronicle:"key"`
    TotalOrders int32  `json:"totalOrders"`
}

func constantKeyGlobalCounter(model readmodels.Model[ConstantKeyGlobalCounter], placed events.Type[ConstantKeyOrderPlaced]) (projections.Declaration, error) {
    builder := projections.NewBuilder("constant-key-global-counter", model)
    projections.From(builder, placed, func(from *projections.FromBuilder[ConstantKeyGlobalCounter, ConstantKeyOrderPlaced]) {
        projections.Count(from, projections.Path[ConstantKeyGlobalCounter, int32]("totalOrders"))
    }, projections.UsingConstantKey("global"))
    return builder.Build()
}
```

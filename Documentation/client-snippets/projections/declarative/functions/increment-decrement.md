```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecFunctionsItemAdded struct {
    Name string `json:"name"`
}

type DecFunctionsItemRemoved struct {
    Name string `json:"name"`
}

type DecFunctionsInventory struct {
    ID       string `json:"id" chronicle:"key"`
    Quantity int32  `json:"quantity"`
}

func decFunctionsInventory(
    model readmodels.Model[DecFunctionsInventory],
    itemAdded events.Type[DecFunctionsItemAdded],
    itemRemoved events.Type[DecFunctionsItemRemoved],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("functions-increment-decrement", model)
    projections.From(builder, itemAdded, func(from *projections.FromBuilder[DecFunctionsInventory, DecFunctionsItemAdded]) {
        projections.Increment(from, projections.Path[DecFunctionsInventory, int32]("quantity"))
    })
    projections.From(builder, itemRemoved, func(from *projections.FromBuilder[DecFunctionsInventory, DecFunctionsItemRemoved]) {
        projections.Decrement(from, projections.Path[DecFunctionsInventory, int32]("quantity"))
    })
    return builder.Build()
}
```

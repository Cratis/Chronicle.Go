```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type InitialValuesStockReceived struct {
    Quantity int32 `json:"quantity"`
}

type InitialValuesStockReserved struct {
    Quantity int32 `json:"quantity"`
}

type InitialValuesInventoryItem struct {
    ID            string    `json:"id" chronicle:"key"`
    CurrentStock  int32     `json:"currentStock"`
    ReservedStock int32     `json:"reservedStock"`
    LastUpdated   time.Time `json:"lastUpdated"`
    MinimumLevel  int32     `json:"minimumLevel"`
    MaximumLevel  int32     `json:"maximumLevel"`
    ReorderPoint  int32     `json:"reorderPoint"`
}

func initialValuesInventoryItem(
    model readmodels.Model[InitialValuesInventoryItem],
    stockReceived events.Type[InitialValuesStockReceived],
    stockReserved events.Type[InitialValuesStockReserved],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("initial-values-partial-events", model,
        projections.WithInitialValues(InitialValuesInventoryItem{MinimumLevel: 10, MaximumLevel: 1000, ReorderPoint: 20, LastUpdated: time.Unix(0, 0).UTC()}))
    projections.From(builder, stockReceived, func(from *projections.FromBuilder[InitialValuesInventoryItem, InitialValuesStockReceived]) {
        projections.Add(from, projections.Path[InitialValuesInventoryItem, int32]("currentStock"), projections.Path[InitialValuesStockReceived, int32]("quantity"))
        projections.Context(from, projections.Path[InitialValuesInventoryItem, time.Time]("lastUpdated"), "occurred")
    })
    projections.From(builder, stockReserved, func(from *projections.FromBuilder[InitialValuesInventoryItem, InitialValuesStockReserved]) {
        projections.Add(from, projections.Path[InitialValuesInventoryItem, int32]("reservedStock"), projections.Path[InitialValuesStockReserved, int32]("quantity"))
        projections.Context(from, projections.Path[InitialValuesInventoryItem, time.Time]("lastUpdated"), "occurred")
    })
    return builder.Build()
}
```

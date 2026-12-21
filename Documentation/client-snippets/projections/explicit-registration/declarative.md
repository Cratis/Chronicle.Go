```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ExRgDStockReceived struct {
    Sku      string `json:"sku"`
    Quantity int32  `json:"quantity"`
}

type ExRgDStockPicked struct {
    Sku      string `json:"sku"`
    Quantity int32  `json:"quantity"`
}

type ExRgDWarehouseStock struct {
    ID       string `json:"id" chronicle:"key"`
    Sku      string `json:"sku"`
    Quantity int32  `json:"quantity"`
}

func registerWarehouseStock(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[ExRgDWarehouseStock], received events.Type[ExRgDStockReceived], picked events.Type[ExRgDStockPicked], sku string) (readmodels.Instance[ExRgDWarehouseStock], error) {
    builder := projections.NewBuilder("warehouse-stock", model)
    projections.From(builder, received, func(from *projections.FromBuilder[ExRgDWarehouseStock, ExRgDStockReceived]) {
        projections.Add(from, projections.Path[ExRgDWarehouseStock, int32]("quantity"), projections.Path[ExRgDStockReceived, int32]("quantity"))
    }, projections.UsingKey(projections.Path[ExRgDStockReceived, string]("sku")))
    projections.From(builder, picked, func(from *projections.FromBuilder[ExRgDWarehouseStock, ExRgDStockPicked]) {
        projections.Subtract(from, projections.Path[ExRgDWarehouseStock, int32]("quantity"), projections.Path[ExRgDStockPicked, int32]("quantity"))
    }, projections.UsingKey(projections.Path[ExRgDStockPicked, string]("sku")))
    declaration, err := builder.Build()
    if err != nil {
        return readmodels.Instance[ExRgDWarehouseStock]{}, err
    }
    if _, err := store.RegisterProjection(ctx, declaration); err != nil {
        return readmodels.Instance[ExRgDWarehouseStock]{}, err
    }

    // The read model is now an ordinary read model: read it like any other.
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(sku))
}
```

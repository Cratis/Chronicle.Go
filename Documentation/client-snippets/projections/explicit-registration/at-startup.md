```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ExRgStockReceived struct {
    Sku      string `json:"sku"`
    Quantity int32  `json:"quantity"`
}

type ExRgStockPicked struct {
    Sku      string `json:"sku"`
    Quantity int32  `json:"quantity"`
}

type ExRgWarehouseStock struct {
    ID       string `json:"id" chronicle:"key"`
    Sku      string `json:"sku"`
    Quantity int32  `json:"quantity"`
}

type ExRgSupplier struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

func registerExplicitProjections(registry *chronicle.Registry) error {
    received, err := chronicle.RegisterEvent[ExRgStockReceived](registry, events.WithID("explicit-stock-received"))
    if err != nil {
        return err
    }
    picked, err := chronicle.RegisterEvent[ExRgStockPicked](registry, events.WithID("explicit-stock-picked"))
    if err != nil {
        return err
    }
    stock, err := chronicle.RegisterReadModel[ExRgWarehouseStock](registry)
    if err != nil {
        return err
    }
    declaration, err := warehouseStock(stock, received, picked)
    if err != nil {
        return err
    }
    if err := registry.AddProjection(declaration); err != nil {
        return err
    }
    _, err = chronicle.RegisterReadModel[ExRgSupplier](registry)
    return err
}

func warehouseStock(model readmodels.Model[ExRgWarehouseStock], received events.Type[ExRgStockReceived], picked events.Type[ExRgStockPicked]) (projections.Declaration, error) {
    builder := projections.NewBuilder("warehouse-stock", model)
    projections.From(builder, received, func(from *projections.FromBuilder[ExRgWarehouseStock, ExRgStockReceived]) {
        projections.Add(from, projections.Path[ExRgWarehouseStock, int32]("quantity"), projections.Path[ExRgStockReceived, int32]("quantity"))
    }, projections.UsingKey(projections.Path[ExRgStockReceived, string]("sku")))
    projections.From(builder, picked, func(from *projections.FromBuilder[ExRgWarehouseStock, ExRgStockPicked]) {
        projections.Subtract(from, projections.Path[ExRgWarehouseStock, int32]("quantity"), projections.Path[ExRgStockPicked, int32]("quantity"))
    }, projections.UsingKey(projections.Path[ExRgStockPicked, string]("sku")))
    return builder.Build()
}
```

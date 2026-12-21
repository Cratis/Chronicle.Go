```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbFE6InventoryRegistered struct {
    ProductName string `json:"productName"`
}

type MbFE6InventoryAdjusted struct {
    Quantity int32 `json:"quantity"`
}

type MbFE6InventoryStatus struct {
    ID          string    `json:"id" chronicle:"key"`
    ProductName string    `json:"productName"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func mbFE6InventoryStatus(model readmodels.Model[MbFE6InventoryStatus], registered events.Type[MbFE6InventoryRegistered], adjusted events.Type[MbFE6InventoryAdjusted]) (projections.Declaration, error) {
    builder := projections.NewBuilder("inventory-status", model)
    projections.From(builder, registered, nil)
    projections.From(builder, adjusted, nil)
    projections.Every(builder, func(every *projections.EveryBuilder[MbFE6InventoryStatus]) {
        projections.EveryContext(every, projections.Path[MbFE6InventoryStatus, time.Time]("lastUpdated"), "occurred")
    })
    return builder.Build()
}
```

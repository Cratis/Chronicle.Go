```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbFBInventoryRegistered struct {
    ProductName string `json:"productName"`
}

type MbFBInventoryAdjusted struct {
    Quantity int32 `json:"quantity"`
}

type MbFBInventoryStatus struct {
    ID          string    `json:"id" chronicle:"key"`
    ProductName string    `json:"productName"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func mbFBInventoryStatus(model readmodels.Model[MbFBInventoryStatus], registered events.Type[MbFBInventoryRegistered], adjusted events.Type[MbFBInventoryAdjusted]) (projections.Declaration, error) {
    builder := projections.NewBuilder("inventory-status-from-all", model)
    projections.From(builder, registered, nil)
    projections.From(builder, adjusted, nil)
    projections.All(builder, func(every *projections.EveryBuilder[MbFBInventoryStatus]) {
        projections.EveryContext(every, projections.Path[MbFBInventoryStatus, time.Time]("lastUpdated"), "occurred")
    })
    return builder.Build()
}
```

```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclEveryExcludeOrderCreated struct {
    OrderNumber string `json:"orderNumber"`
}

type DeclEveryExcludeOrderAudit struct {
    ID          string    `json:"id" chronicle:"key"`
    OrderNumber string    `json:"orderNumber"`
    LastUpdated time.Time `json:"lastUpdated"`
}

func declEveryExcludeOrderAudit(
    model readmodels.Model[DeclEveryExcludeOrderAudit],
    orderCreated events.Type[DeclEveryExcludeOrderCreated],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("exclude-children-decleveryexclude", model)
    projections.From(builder, orderCreated, nil)
    projections.Every(builder, func(every *projections.EveryBuilder[DeclEveryExcludeOrderAudit]) {
        projections.EveryContext(every, projections.Path[DeclEveryExcludeOrderAudit, time.Time]("lastUpdated"), "occurred")
        every.IncludeChildren(false)
    })
    return builder.Build()
}
```

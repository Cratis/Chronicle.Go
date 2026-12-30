```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ChildAuditOrderPlaced struct {
    CustomerName string `json:"customerName"`
}

type ChildAuditItemAddedToOrder struct {
    ProductID string `json:"productId"`
    Quantity  int32  `json:"quantity"`
}

type ChildAuditProductRenamed struct {
    Name string `json:"name"`
}

type ChildAuditLine struct {
    ProductID   string    `json:"productId"`
    Quantity    int32     `json:"quantity"`
    ProductName string    `json:"productName"`
    LastUpdated time.Time `json:"lastUpdated"`
}

type ChildAuditOrder struct {
    ID           string           `json:"id" chronicle:"key"`
    CustomerName string           `json:"customerName"`
    Lines        []ChildAuditLine `json:"lines"`
}

func childAuditOrder(
    model readmodels.Model[ChildAuditOrder],
    placed events.Type[ChildAuditOrderPlaced],
    added events.Type[ChildAuditItemAddedToOrder],
    renamed events.Type[ChildAuditProductRenamed],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("child-audit-order", model)
    projections.From(builder, placed, nil)
    projections.Children(builder, projections.Path[ChildAuditOrder, []ChildAuditLine]("lines"), func(lines *projections.Builder[ChildAuditLine]) {
        projections.From(lines, added, nil,
            projections.UsingKey(projections.Path[ChildAuditItemAddedToOrder, string]("productId")),
            projections.UsingParentKeyFromContext("eventSourceId"))
        projections.Every(lines, func(every *projections.EveryBuilder[ChildAuditLine]) {
            projections.EveryContext(every, projections.Path[ChildAuditLine, time.Time]("lastUpdated"), "occurred")
        })
        projections.Join(lines, renamed, projections.Path[ChildAuditLine, string]("productId"), func(join *projections.FromBuilder[ChildAuditLine, ChildAuditProductRenamed]) {
            projections.Map(join, projections.Path[ChildAuditLine, string]("productName"), projections.Path[ChildAuditProductRenamed, string]("name"))
        })
    }, projections.IdentifiedBy(projections.Path[ChildAuditLine, string]("productId")))
    return builder.Build()
}
```

```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbIdxJoinOrderPlaced struct {
    ProductID string `json:"productId"`
}

type MbIdxJoinProductRenamed struct {
    Name string `json:"name"`
}

type MbIdxJoinOrder struct {
    ID               string    `json:"id" chronicle:"key"`
    ProductID        string    `json:"productId"`
    ProductName      string    `json:"productName"`
    ProductRenamedAt time.Time `json:"productRenamedAt"`
}

func mbIdxJoinOrder(
    model readmodels.Model[MbIdxJoinOrder],
    orderPlaced events.Type[MbIdxJoinOrderPlaced],
    productRenamed events.Type[MbIdxJoinProductRenamed],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("mbidxjoin", model)
    projections.From(builder, orderPlaced, nil)
    projections.Join(builder, productRenamed, projections.Path[MbIdxJoinOrder, string]("productId"), func(join *projections.FromBuilder[MbIdxJoinOrder, MbIdxJoinProductRenamed]) {
        projections.Map(join, projections.Path[MbIdxJoinOrder, string]("productName"), projections.Path[MbIdxJoinProductRenamed, string]("name"))
        projections.Context(join, projections.Path[MbIdxJoinOrder, time.Time]("productRenamedAt"), "occurred")
    })
    return builder.Build()
}
```

```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type CompositeProductUpdated struct {
    ProductID   string `json:"productId"`
    Variant     string `json:"variant"`
    ProductName string `json:"productName"`
}

type CompositeProductKey struct {
    ProductID string `json:"productId"`
    Variant   string `json:"variant"`
}

type CompositeOrderLine struct {
    ID          string `json:"id" chronicle:"key"`
    ProductKey  string `json:"productKey"`
    ProductName string `json:"productName"`
}

func compositeOrderLine(model readmodels.Model[CompositeOrderLine], updated events.Type[CompositeProductUpdated]) (projections.Declaration, error) {
    builder := projections.NewBuilder("composite-order-line", model)
    projections.Join(builder, updated, projections.Path[CompositeOrderLine, string]("productKey"), func(join *projections.FromBuilder[CompositeOrderLine, CompositeProductUpdated]) {
        projections.Map(join, projections.Path[CompositeOrderLine, string]("productName"), projections.Path[CompositeProductUpdated, string]("productName"))
    }, projections.UsingCompositeKey(func(key *projections.CompositeKeyBuilder[CompositeProductKey, CompositeProductUpdated]) {
        projections.KeyPart(key, projections.Path[CompositeProductKey, string]("productId"), projections.Path[CompositeProductUpdated, string]("productId"))
        projections.KeyPart(key, projections.Path[CompositeProductKey, string]("variant"), projections.Path[CompositeProductUpdated, string]("variant"))
    }))
    return builder.Build()
}
```

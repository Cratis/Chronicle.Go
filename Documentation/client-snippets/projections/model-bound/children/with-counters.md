```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChCntItemAddedToCart struct {
    ItemID          string  `json:"itemId"`
    ProductName     string  `json:"productName"`
    Price           float64 `json:"price"`
    InitialQuantity int32   `json:"initialQuantity"`
}

type MbChCntQuantityIncreased struct {
    ItemID string `json:"itemId"`
}

type MbChCntQuantityDecreased struct {
    ItemID string `json:"itemId"`
}

type MbChCntCartItem struct {
    ID          string  `json:"id" chronicle:"key"`
    ProductName string  `json:"productName" chronicle:"set(MbChCntItemAddedToCart,from=productName)"`
    Price       float64 `json:"price" chronicle:"set(MbChCntItemAddedToCart,from=price)"`
    Quantity    int32   `json:"quantity" chronicle:"set(MbChCntItemAddedToCart,from=initialQuantity);increment(MbChCntQuantityIncreased);decrement(MbChCntQuantityDecreased)"`
}

type MbChCntShoppingCart struct {
    CartID string            `json:"cartId" chronicle:"key"`
    Items  []MbChCntCartItem `json:"items" chronicle:"children(MbChCntItemAddedToCart,key=itemId,identified-by=id)"`
}

func registerMbChCntShoppingCart(registry *chronicle.Registry) (readmodels.Model[MbChCntShoppingCart], error) {
    _, err := chronicle.RegisterEvent[MbChCntItemAddedToCart](registry, events.WithID("mb-ch-cnt-item-added-to-cart"))
    if err != nil {
        return readmodels.Model[MbChCntShoppingCart]{}, err
    }
    quantityIncreased, err := chronicle.RegisterEvent[MbChCntQuantityIncreased](registry, events.WithID("mb-ch-cnt-quantity-increased"))
    if err != nil {
        return readmodels.Model[MbChCntShoppingCart]{}, err
    }
    quantityDecreased, err := chronicle.RegisterEvent[MbChCntQuantityDecreased](registry, events.WithID("mb-ch-cnt-quantity-decreased"))
    if err != nil {
        return readmodels.Model[MbChCntShoppingCart]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChCntShoppingCart](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.WithNodes(projections.Node[MbChCntCartItem](
            projections.FromEvent(quantityIncreased, projections.UsingKey(projections.Path[MbChCntQuantityIncreased, string]("itemId"))),
            projections.FromEvent(quantityDecreased, projections.UsingKey(projections.Path[MbChCntQuantityDecreased, string]("itemId")))))))
}
```

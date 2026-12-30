```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbRm4ShoppingCartCreated struct {
    CustomerName string `json:"customerName"`
}

type MbRm4ItemAddedToCart struct {
    ItemID      string  `json:"itemId"`
    ProductName string  `json:"productName"`
    Price       float64 `json:"price"`
}

type MbRm4ItemRemovedFromCart struct {
    CartID string `json:"cartId"`
    ItemID string `json:"itemId"`
}

type MbRm4CartCheckedOut struct{}

type MbRm4CartAbandoned struct{}

type MbRm4CartItem struct {
    ID          string  `json:"id" chronicle:"key"`
    ProductName string  `json:"productName" chronicle:"set(MbRm4ItemAddedToCart,from=productName)"`
    Price       float64 `json:"price" chronicle:"set(MbRm4ItemAddedToCart,from=price)"`
}

type MbRm4ShoppingCart struct {
    ID       string          `json:"id" chronicle:"key"`
    Customer string          `json:"customer" chronicle:"set(MbRm4ShoppingCartCreated,from=customerName)"`
    Items    []MbRm4CartItem `json:"items" chronicle:"children(MbRm4ItemAddedToCart,key=itemId,identified-by=id);remove(MbRm4ItemRemovedFromCart,key=itemId,parent-key=cartId)"`
}

func registerMbRm4ShoppingCart(registry *chronicle.Registry) (readmodels.Model[MbRm4ShoppingCart], error) {
    shoppingCartCreated, err := chronicle.RegisterEvent[MbRm4ShoppingCartCreated](registry, events.WithID("mb-rm4-shopping-cart-created"))
    if err != nil {
        return readmodels.Model[MbRm4ShoppingCart]{}, err
    }
    _, err = chronicle.RegisterEvent[MbRm4ItemAddedToCart](registry, events.WithID("mb-rm4-item-added-to-cart"))
    if err != nil {
        return readmodels.Model[MbRm4ShoppingCart]{}, err
    }
    _, err = chronicle.RegisterEvent[MbRm4ItemRemovedFromCart](registry, events.WithID("mb-rm4-item-removed-from-cart"))
    if err != nil {
        return readmodels.Model[MbRm4ShoppingCart]{}, err
    }
    cartCheckedOut, err := chronicle.RegisterEvent[MbRm4CartCheckedOut](registry, events.WithID("mb-rm4-cart-checked-out"))
    if err != nil {
        return readmodels.Model[MbRm4ShoppingCart]{}, err
    }
    cartAbandoned, err := chronicle.RegisterEvent[MbRm4CartAbandoned](registry, events.WithID("mb-rm4-cart-abandoned"))
    if err != nil {
        return readmodels.Model[MbRm4ShoppingCart]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbRm4ShoppingCart](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(shoppingCartCreated),
        projections.RemovedWith(cartCheckedOut),
        projections.RemovedWith(cartAbandoned)))
}
```

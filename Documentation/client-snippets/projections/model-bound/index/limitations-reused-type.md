```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbIdxScopedOrderPlaced struct {
    CustomerName string `json:"customerName"`
}

type MbIdxScopedProductRegistered struct {
    Name string `json:"name"`
}

type MbIdxScopedAddress struct {
    Name string `json:"name"`
}

type MbIdxScopedOrder struct {
    ID              string              `json:"id" chronicle:"key"`
    BillingAddress  *MbIdxScopedAddress `json:"billingAddress"`
    ShippingAddress *MbIdxScopedAddress `json:"shippingAddress"`
}

func mbIdxScopedOrder(model readmodels.Model[MbIdxScopedOrder], placed events.Type[MbIdxScopedOrderPlaced], registered events.Type[MbIdxScopedProductRegistered]) (projections.Declaration, error) {
    builder := projections.NewBuilder("scoped-address-order", model)
    projections.From(builder, placed, nil)
    // The same Address type carries a different mapping in each nested scope.
    projections.Nested(builder, projections.Path[MbIdxScopedOrder, *MbIdxScopedAddress]("billingAddress"), func(nested *projections.Builder[MbIdxScopedAddress]) {
        projections.From(nested, placed, func(from *projections.FromBuilder[MbIdxScopedAddress, MbIdxScopedOrderPlaced]) {
            projections.Map(from, projections.Path[MbIdxScopedAddress, string]("name"), projections.Path[MbIdxScopedOrderPlaced, string]("customerName"))
        })
    })
    projections.Nested(builder, projections.Path[MbIdxScopedOrder, *MbIdxScopedAddress]("shippingAddress"), func(nested *projections.Builder[MbIdxScopedAddress]) {
        projections.From(nested, registered, func(from *projections.FromBuilder[MbIdxScopedAddress, MbIdxScopedProductRegistered]) {
            projections.Map(from, projections.Path[MbIdxScopedAddress, string]("name"), projections.Path[MbIdxScopedProductRegistered, string]("name"))
        })
    })
    return builder.Build()
}
```

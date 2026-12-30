```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type EmptyChildrenOrderPlaced struct {
    Customer string `json:"customer"`
}

type EmptyChildrenLineItemAdded struct {
    ItemID      string `json:"itemId"`
    ProductName string `json:"productName"`
    Quantity    int32  `json:"quantity"`
}

type EmptyChildrenLineItem struct {
    ID          string `json:"id" chronicle:"key"`
    ProductName string `json:"productName"`
    Quantity    int32  `json:"quantity"`
}

type EmptyChildrenOrder struct {
    OrderID  string                  `json:"orderId" chronicle:"key"`
    Customer string                  `json:"customer" chronicle:"set(EmptyChildrenOrderPlaced)"`
    Lines    []EmptyChildrenLineItem `json:"lines" chronicle:"children(EmptyChildrenLineItemAdded,key=itemId,identified-by=id)"`
}

// Lines is a slice: an order with no line items reads back as an empty collection,
// so ranging over it never needs a guard.
func registerEmptyChildrenOrder(registry *chronicle.Registry) (readmodels.Model[EmptyChildrenOrder], error) {
    if _, err := chronicle.RegisterEvent[EmptyChildrenOrderPlaced](registry, events.WithID("empty-children-order-placed")); err != nil {
        return readmodels.Model[EmptyChildrenOrder]{}, err
    }
    if _, err := chronicle.RegisterEvent[EmptyChildrenLineItemAdded](registry, events.WithID("empty-children-line-item-added")); err != nil {
        return readmodels.Model[EmptyChildrenOrder]{}, err
    }
    return chronicle.RegisterReadModel[EmptyChildrenOrder](registry)
}
```

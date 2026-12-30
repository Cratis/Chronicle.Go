```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "fmt"
)

type TrManyProductStockChanged struct {
    ProductID   string `json:"productId"`
    NewQuantity int32  `json:"newQuantity"`
}

func registerTrManyReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TrManyProductStockChanged](registry, events.WithID("tr-many-product-stock-changed")); err != nil {
        return err
    }
    // Tags only label the reactor; they never filter which events it receives.
    return chronicle.RegisterReactorHandler(registry, "inventory-sync",
        func(ctx context.Context, event TrManyProductStockChanged) error {
            fmt.Println("Sync stock for", event.ProductID)
            return nil
        },
        reactors.WithTags("Integration", "ExternalAPI", "Inventory"))
}
```

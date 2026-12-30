```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type MpsProduct struct {
    ID    string  `json:"id" chronicle:"key"`
    Name  string  `json:"name"`
    Price float64 `json:"price"`
}

type ProductDashboard struct {
    subscription *readmodels.Subscription[[]MpsProduct]
}

func startProductDashboard(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[MpsProduct]) (*ProductDashboard, error) {
    subscription, err := readmodels.For(store.ReadModels(), model).Materialized().ObserveInstances(ctx, &readmodels.Window{Take: 100})
    if err != nil {
        return nil, err
    }
    dashboard := &ProductDashboard{subscription: subscription}
    go func() {
        for products, err := range subscription.Values() {
            if err != nil {
                return
            }
            dashboard.updateView(products)
        }
    }()
    return dashboard, nil
}

func (d *ProductDashboard) updateView(products []MpsProduct) { /* ... */ }

func (d *ProductDashboard) Close() error { return d.subscription.Close() }
```

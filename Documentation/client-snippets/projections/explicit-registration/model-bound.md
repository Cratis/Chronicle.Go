```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ExRgMSupplierOnboarded struct {
    Name string `json:"name"`
}

type ExRgMSupplier struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

func registerSupplier(ctx context.Context, store *chronicle.EventStore) error {
    model, err := readmodels.Define[ExRgMSupplier]()
    if err != nil {
        return err
    }
    _, err = store.RegisterProjection(ctx, projections.ModelBound(model))
    return err
}
```

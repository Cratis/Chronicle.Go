```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbFE4ProductRenamed struct {
    Name    string `json:"name"`
    Version int32  `json:"version"`
}

type MbFE4ProductPriceChanged struct {
    Price   float64 `json:"price"`
    Version int32   `json:"version"`
}

type MbFE4ProductVersion struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Price   float64 `json:"price"`
    Version int32   `json:"version" chronicle:"every(from=version)"`
}

func registerMbFE4ProductVersion(registry *chronicle.Registry) (readmodels.Model[MbFE4ProductVersion], error) {
    productRenamed, err := chronicle.RegisterEvent[MbFE4ProductRenamed](registry, events.WithID("mb-f-e4-product-renamed"))
    if err != nil {
        return readmodels.Model[MbFE4ProductVersion]{}, err
    }
    productPriceChanged, err := chronicle.RegisterEvent[MbFE4ProductPriceChanged](registry, events.WithID("mb-f-e4-product-price-changed"))
    if err != nil {
        return readmodels.Model[MbFE4ProductVersion]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbFE4ProductVersion](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(productRenamed),
        projections.FromEvent(productPriceChanged)))
}
```

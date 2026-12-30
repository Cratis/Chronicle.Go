```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbFAProductRenamed struct {
    Name    string `json:"name"`
    Version int32  `json:"version"`
}

type MbFAProductPriceChanged struct {
    Price   float64 `json:"price"`
    Version int32   `json:"version"`
}

type MbFAProductVersion struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Price   float64 `json:"price"`
    Version int32   `json:"version" chronicle:"all(from=version)"`
}

func registerMbFAProductVersion(registry *chronicle.Registry) (readmodels.Model[MbFAProductVersion], error) {
    productRenamed, err := chronicle.RegisterEvent[MbFAProductRenamed](registry, events.WithID("mb-f-a-product-renamed"))
    if err != nil {
        return readmodels.Model[MbFAProductVersion]{}, err
    }
    productPriceChanged, err := chronicle.RegisterEvent[MbFAProductPriceChanged](registry, events.WithID("mb-f-a-product-price-changed"))
    if err != nil {
        return readmodels.Model[MbFAProductVersion]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbFAProductVersion](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(productRenamed),
        projections.FromEvent(productPriceChanged)))
}
```

```go
import (
    "time"


    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NestedPromotionProductListed struct {
    Name      string  `json:"name"`
    BasePrice float64 `json:"basePrice"`
}

type NestedPromotionApplied struct {
    Label           string    `json:"label"`
    DiscountPercent int32     `json:"discountPercent"`
    ValidUntil      time.Time `json:"validUntil"`
}

type NestedPromotionRemoved struct{}

type NestedPromotion struct {
    Label           string    `json:"label"`
    DiscountPercent int32     `json:"discountPercent"`
    ValidUntil      time.Time `json:"validUntil"`
}

type NestedPromotionProduct struct {
    ID        string           `json:"id" chronicle:"key"`
    Name      string           `json:"name"`
    BasePrice float64          `json:"basePrice"`
    Promotion *NestedPromotion `json:"promotion"`
}

func nestedPromotionProduct(
    model readmodels.Model[NestedPromotionProduct],
    listed events.Type[NestedPromotionProductListed],
    applied events.Type[NestedPromotionApplied],
    removed events.Type[NestedPromotionRemoved],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("nested-promotion-product", model)
    projections.From(builder, listed, nil)
    projections.Nested(builder, projections.Path[NestedPromotionProduct, *NestedPromotion]("promotion"), func(promotion *projections.Builder[NestedPromotion]) {
        projections.From(promotion, applied, nil)
    }, projections.ClearWith(removed))
    return builder.Build()
}
```

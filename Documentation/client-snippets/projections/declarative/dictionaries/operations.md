```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecDictionaryItemSold struct {
    Category string `json:"category"`
    Quantity int64  `json:"quantity"`
}

type DecDictionarySales struct {
    ID                  string               `json:"id" chronicle:"key"`
    UnitsByCategory     map[string]int64     `json:"unitsByCategory"`
    SalesByCategory     map[string]int64     `json:"salesByCategory"`
    SalesByUser         map[string]int64     `json:"salesByUser"`
    FirstSaleByCategory map[string]time.Time `json:"firstSaleByCategory"`
}

func decDictionarySales(model readmodels.Model[DecDictionarySales], sold events.Type[DecDictionaryItemSold]) (projections.Declaration, error) {
    builder := projections.NewBuilder("dec-dictionary-sales", model)
    projections.From(builder, sold, func(from *projections.FromBuilder[DecDictionarySales, DecDictionaryItemSold]) {
        category := projections.KeyFromEvent(projections.Path[DecDictionaryItemSold, string]("category"))
        projections.Add(from, projections.Entry(projections.Path[DecDictionarySales, map[string]int64]("unitsByCategory"), category), projections.Path[DecDictionaryItemSold, int64]("quantity"))
        projections.Increment(from, projections.Entry(projections.Path[DecDictionarySales, map[string]int64]("salesByCategory"), category))
        projections.Count(from, projections.Entry(projections.Path[DecDictionarySales, map[string]int64]("salesByUser"), projections.KeyFromCausedBy(projections.CausedBySubject)))
        projections.ContextOnce(from, projections.Entry(projections.Path[DecDictionarySales, map[string]time.Time]("firstSaleByCategory"), category), "occurred")
    })
    return builder.Build()
}
```

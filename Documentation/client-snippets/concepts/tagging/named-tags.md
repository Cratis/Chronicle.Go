```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type TaggingCatalogItemImported struct {
    Sku   string `json:"sku"`
    Title string `json:"title"`
}

func registerCatalogItemImported(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterEvent[TaggingCatalogItemImported](registry, events.WithID("tagging-catalog-item-imported"), events.WithTags("catalog"))
    return err
}

func importCatalogItem(ctx context.Context, store *chronicle.EventStore, itemID events.SourceID, sku, title, batchID string) (eventsequences.AppendOperationResult, error) {
    // Plain tags: ["catalog", "import"]
    // Named tags: import-batch = <batchID>, source-system = erp
    return store.EventLog().AppendWithMetadata(ctx, itemID, TaggingCatalogItemImported{Sku: sku, Title: title},
        eventsequences.WithNamedTags(
            events.NamedTag{Name: "import-batch", Value: batchID},
            events.NamedTag{Name: "source-system", Value: "erp"}),
        eventsequences.WithTags("import"))
}
```

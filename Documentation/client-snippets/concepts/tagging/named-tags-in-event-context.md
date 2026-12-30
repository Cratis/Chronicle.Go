```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "strings"
    "fmt"
)

type TaggingCatalogItemImported struct {
    Sku   string `json:"sku"`
    Title string `json:"title"`
}

type taggingCatalogImportTracker struct{}

// Imported receives the event context after the event.
func (taggingCatalogImportTracker) Imported(event TaggingCatalogItemImported, ec events.Context) {
    // Names and values compare exactly (ordinal, case-sensitive).
    // A name can carry more than one value, so read every match.
    var batchIDs []string
    for _, tag := range ec.NamedTags {
        if tag.Name == "import-batch" {
            batchIDs = append(batchIDs, tag.Value)
        }
    }
    fmt.Printf("%s imported in batch(es) %s\n", event.Sku, strings.Join(batchIDs, ", "))
}

func registerTaggingCatalogImportTracker(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[TaggingCatalogItemImported](registry, events.WithID("tagging-catalog-item-imported")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[taggingCatalogImportTracker](registry, func() taggingCatalogImportTracker { return taggingCatalogImportTracker{} },
        reactors.WithID("tagging-catalog-import-tracker"))
}
```

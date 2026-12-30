```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type TaggingDynamicTagsEventOccurred struct {
    Data string `json:"data"`
}

func recordProductionCritical(ctx context.Context, store *chronicle.EventStore, id events.SourceID) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, id, TaggingDynamicTagsEventOccurred{Data: "production issue"},
        eventsequences.WithTags("production", "critical"))
    return err
}

func recordDevelopmentTest(ctx context.Context, store *chronicle.EventStore, id events.SourceID) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, id, TaggingDynamicTagsEventOccurred{Data: "test run"},
        eventsequences.WithTags("development", "testing"))
    return err
}

func recordBatchMigration(ctx context.Context, store *chronicle.EventStore, id events.SourceID) error {
    _, err := store.EventLog().AppendWithMetadata(ctx, id, TaggingDynamicTagsEventOccurred{Data: "batch migration"},
        eventsequences.WithTags("migration", "batch-process"))
    return err
}
```

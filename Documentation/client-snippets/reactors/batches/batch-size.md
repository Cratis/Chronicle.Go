```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/observation"
)

type RbAProductListed struct {
    Name string `json:"name"`
}

type RbAProductSearch interface {
    Index(ctx context.Context, names []string) error
}

type RbAProductSearchIndexer struct {
    search RbAProductSearch
}

// The kernel decides how many events a page holds; the method receives one page at a time.
func (i *RbAProductSearchIndexer) Index(ctx context.Context, batch *observation.EventBatch) error {
    names := make([]string, 0)
    for _, item := range batch.All() {
        names = append(names, item.Event.(RbAProductListed).Name)
    }
    return i.search.Index(ctx, names)
}

func registerRbAProductSearchIndexer(registry *chronicle.Registry, search RbAProductSearch) error {
    if _, err := chronicle.RegisterEvent[RbAProductListed](registry, events.WithID("rb-a-product-listed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RbAProductSearchIndexer](registry, func() *RbAProductSearchIndexer { return &RbAProductSearchIndexer{search: search} },
        reactors.WithBatchMethod("Index", observation.Observes[RbAProductListed]()))
}
```

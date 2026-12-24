```go
import (
    chronicle "github.com/cratis/chronicle.go"
)

// Anchors the logical identity shared by the variants. It is deliberately not a read model itself.
type DecVariantWorkItem struct{}

type DecVariantBacklogItem struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

type DecVariantPullRequestItem struct {
    ID             string `json:"id" chronicle:"key"`
    PullRequestURL string `json:"pullRequestUrl"`
}

func registerVariantModels(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterReadModel[DecVariantBacklogItem](registry); err != nil {
        return err
    }
    _, err := chronicle.RegisterReadModel[DecVariantPullRequestItem](registry)
    return err
}
```

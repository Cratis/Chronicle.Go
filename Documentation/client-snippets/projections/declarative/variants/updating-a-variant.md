```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecVariantUpdWorkItem struct{}

type DecVariantUpdPullRequestCreated struct {
    PullRequestURL string `json:"pullRequestUrl"`
}

type DecVariantUpdBuildCompleted struct {
    BuildStatus string `json:"buildStatus"`
}

type DecVariantUpdPullRequestItem struct {
    ID             string `json:"id" chronicle:"key"`
    PullRequestURL string `json:"pullRequestUrl"`
    BuildStatus    string `json:"buildStatus"`
}

// BuildCompleted is not the entering event, so it is an update-only join: it can bring an
// already-active instance up to date but never creates one on its own.
func decVariantUpdPullRequestItem(
    model readmodels.Model[DecVariantUpdPullRequestItem],
    pullRequestCreated events.Type[DecVariantUpdPullRequestCreated],
    buildCompleted events.Type[DecVariantUpdBuildCompleted],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("decvariantupd-pull-request", model, projections.VariantOf[DecVariantUpdWorkItem](), projections.EntersOn(pullRequestCreated))
    projections.From(builder, buildCompleted, nil)
    return builder.Build()
}
```

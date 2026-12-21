```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbVarUpdWorkItem struct{}

type MbVarUpdPullRequestCreated struct {
    PullRequestURL string `json:"pullRequestUrl"`
}

type MbVarUpdBuildCompleted struct {
    BuildStatus string `json:"buildStatus"`
}

type MbVarUpdPullRequestItem struct {
    ID             string `json:"id" chronicle:"key"`
    PullRequestURL string `json:"pullRequestUrl" chronicle:"set(MbVarUpdPullRequestCreated,from=pullRequestUrl)"`
    BuildStatus    string `json:"buildStatus" chronicle:"set(MbVarUpdBuildCompleted,from=buildStatus)"`
}

// BuildStatus is mapped from BuildCompleted, which is not this variant's entering event, so it
// is an update-only join: it can bring an already-active instance up to date but never creates
// one on its own.
func mbVarUpdPullRequestItem(
    model readmodels.Model[MbVarUpdPullRequestItem],
    pullRequestCreated events.Type[MbVarUpdPullRequestCreated],
    buildCompleted events.Type[MbVarUpdBuildCompleted],
) projections.Declaration {
    return projections.ModelBound(model, projections.VariantOf[MbVarUpdWorkItem](), projections.EntersOn(pullRequestCreated))
}
```

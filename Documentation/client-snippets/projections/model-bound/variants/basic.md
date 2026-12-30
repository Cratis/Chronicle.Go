```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

// Anchors the logical identity shared by every variant. It is deliberately not a read model itself.
type MbVarWorkItem struct{}

type MbVarIssueCreated struct {
    Title string `json:"title"`
}

type MbVarPullRequestCreated struct {
    PullRequestURL string `json:"pullRequestUrl"`
}

type MbVarBacklogItem struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

type MbVarPullRequestItem struct {
    ID             string `json:"id" chronicle:"key"`
    PullRequestURL string `json:"pullRequestUrl" chronicle:"set(MbVarPullRequestCreated,from=pullRequestUrl)"`
}

func mbVarVariants(
    backlog readmodels.Model[MbVarBacklogItem],
    pullRequest readmodels.Model[MbVarPullRequestItem],
    issueCreated events.Type[MbVarIssueCreated],
    pullRequestCreated events.Type[MbVarPullRequestCreated],
) ([]projections.Declaration, error) {
    return []projections.Declaration{
        projections.ModelBound(backlog, projections.VariantOf[MbVarWorkItem](), projections.EntersOn(issueCreated)),
        projections.ModelBound(pullRequest, projections.VariantOf[MbVarWorkItem](), projections.EntersOn(pullRequestCreated)),
    }, nil
}
```

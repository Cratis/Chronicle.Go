```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

// Anchors the logical identity shared by every variant. It is deliberately not a read model itself.
type MbVarFullWorkItem struct{}

type MbVarFullIssueCreated struct {
    Title string `json:"title"`
}

type MbVarFullPullRequestCreated struct {
    PullRequestURL string `json:"pullRequestUrl"`
}

type MbVarFullBuildCompleted struct {
    BuildStatus string `json:"buildStatus"`
}

type MbVarFullTitleChanged struct {
    Title string `json:"title"`
}

type MbVarFullBacklogItem struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

type MbVarFullPullRequestItem struct {
    ID             string `json:"id" chronicle:"key"`
    PullRequestURL string `json:"pullRequestUrl" chronicle:"set(MbVarFullPullRequestCreated,from=pullRequestUrl)"`
    BuildStatus    string `json:"buildStatus" chronicle:"set(MbVarFullBuildCompleted,from=buildStatus)"`
}

func mbVarFullVariants(
    backlog readmodels.Model[MbVarFullBacklogItem],
    pullRequest readmodels.Model[MbVarFullPullRequestItem],
    issueCreated events.Type[MbVarFullIssueCreated],
    pullRequestCreated events.Type[MbVarFullPullRequestCreated],
    buildCompleted events.Type[MbVarFullBuildCompleted],
    titleChanged events.Type[MbVarFullTitleChanged],
) ([]projections.Declaration, error) {
    return []projections.Declaration{
        projections.ModelBound(backlog, projections.VariantOf[MbVarFullWorkItem](), projections.EntersOn(issueCreated)),
        projections.ModelBound(pullRequest, projections.VariantOf[MbVarFullWorkItem](), projections.EntersOn(pullRequestCreated)),
    }, nil
}
```

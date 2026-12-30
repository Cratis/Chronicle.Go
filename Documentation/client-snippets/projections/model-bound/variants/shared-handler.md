```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

// Anchors the logical identity shared by every variant. It is deliberately not a read model itself.
type MbVarSharedWorkItem struct{}

type MbVarSharedIssueCreated struct {
    Title string `json:"title"`
}

type MbVarSharedPullRequestCreated struct {
    PullRequestURL string `json:"pullRequestUrl"`
}

type MbVarSharedTitleChanged struct {
    Title string `json:"title"`
}

type MbVarSharedBacklogItem struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

type MbVarSharedPullRequestItem struct {
    ID             string `json:"id" chronicle:"key"`
    Title          string `json:"title"`
    PullRequestURL string `json:"pullRequestUrl" chronicle:"set(MbVarSharedPullRequestCreated,from=pullRequestUrl)"`
}

// Shared handlers map the same property on every variant; the property must exist on each one.
type MbVarSharedSharedWorkItem struct {
    Title string `json:"title" chronicle:"set(MbVarSharedTitleChanged)"`
}

func mbVarSharedVariants(
    backlog readmodels.Model[MbVarSharedBacklogItem],
    pullRequest readmodels.Model[MbVarSharedPullRequestItem],
    issueCreated events.Type[MbVarSharedIssueCreated],
    pullRequestCreated events.Type[MbVarSharedPullRequestCreated],
    titleChanged events.Type[MbVarSharedTitleChanged],
) ([]projections.Declaration, error) {
    shared, err := projections.Global[MbVarSharedSharedWorkItem](projections.GlobalFor[MbVarSharedWorkItem]())
    if err != nil {
        return nil, err
    }
    return []projections.Declaration{
        projections.ModelBound(backlog, projections.VariantOf[MbVarSharedWorkItem](), projections.EntersOn(issueCreated)),
        projections.ModelBound(pullRequest, projections.VariantOf[MbVarSharedWorkItem](), projections.EntersOn(pullRequestCreated)),
        shared,
    }, nil
}
```

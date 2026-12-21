```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecVariantFullWorkItem struct{}

type DecVariantFullIssueCreated struct {
    Title string `json:"title"`
}

type DecVariantFullPullRequestCreated struct {
    PullRequestURL string `json:"pullRequestURL"`
}

type DecVariantFullBuildCompleted struct {
    BuildStatus string `json:"buildStatus"`
}

type DecVariantFullBacklogItem struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

type DecVariantFullPullRequestItem struct {
    ID             string `json:"id" chronicle:"key"`
    PullRequestURL string `json:"pullRequestURL"`
    BuildStatus    string `json:"buildStatus"`
}

func decVariantFullVariants(
    backlog readmodels.Model[DecVariantFullBacklogItem],
    pullRequest readmodels.Model[DecVariantFullPullRequestItem],
    issueCreated events.Type[DecVariantFullIssueCreated],
    pullRequestCreated events.Type[DecVariantFullPullRequestCreated],
    buildCompleted events.Type[DecVariantFullBuildCompleted],
) ([]projections.Declaration, error) {
    // The variant an entity is in before a pull request exists for it.
    backlogBuilder := projections.NewBuilder("decvariantfull-backlog", backlog, projections.VariantOf[DecVariantFullWorkItem](), projections.EntersOn(issueCreated))
    backlogDeclaration, err := backlogBuilder.Build()
    if err != nil {
        return nil, err
    }

    // The variant an entity enters when a pull request is created.
    pullRequestBuilder := projections.NewBuilder("decvariantfull-pull-request", pullRequest, projections.VariantOf[DecVariantFullWorkItem](), projections.EntersOn(pullRequestCreated))
    projections.From(pullRequestBuilder, buildCompleted, nil)
    pullRequestDeclaration, err := pullRequestBuilder.Build()
    if err != nil {
        return nil, err
    }
    return []projections.Declaration{backlogDeclaration, pullRequestDeclaration}, nil
}
```

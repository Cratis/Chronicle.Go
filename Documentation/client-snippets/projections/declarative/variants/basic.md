```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecVariantWorkItem struct{}

type DecVariantIssueCreated struct {
    Title string `json:"title"`
}

type DecVariantPullRequestCreated struct {
    PullRequestURL string `json:"pullRequestUrl"`
}

type DecVariantBacklogItem struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}

type DecVariantPullRequestItem struct {
    ID             string `json:"id" chronicle:"key"`
    PullRequestURL string `json:"pullRequestUrl"`
}

func decVariantVariants(
    backlog readmodels.Model[DecVariantBacklogItem],
    pullRequest readmodels.Model[DecVariantPullRequestItem],
    issueCreated events.Type[DecVariantIssueCreated],
    pullRequestCreated events.Type[DecVariantPullRequestCreated],
) ([]projections.Declaration, error) {
    // The variant an entity is in before a pull request exists for it.
    backlogBuilder := projections.NewBuilder("decvariant-backlog", backlog, projections.VariantOf[DecVariantWorkItem](), projections.EntersOn(issueCreated))
    backlogDeclaration, err := backlogBuilder.Build()
    if err != nil {
        return nil, err
    }

    // The variant an entity enters when a pull request is created.
    pullRequestBuilder := projections.NewBuilder("decvariant-pull-request", pullRequest, projections.VariantOf[DecVariantWorkItem](), projections.EntersOn(pullRequestCreated))
    pullRequestDeclaration, err := pullRequestBuilder.Build()
    if err != nil {
        return nil, err
    }
    return []projections.Declaration{backlogDeclaration, pullRequestDeclaration}, nil
}
```

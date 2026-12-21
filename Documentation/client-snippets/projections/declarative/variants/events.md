```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type DecVariantIssueCreated struct {
    Title string `json:"title"`
}

type DecVariantPullRequestCreated struct {
    PullRequestURL string `json:"pullRequestURL"`
}

func registerVariantEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[DecVariantIssueCreated](registry, events.WithID("dec-variant-issue-created")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[DecVariantPullRequestCreated](registry, events.WithID("dec-variant-pull-request-created"))
    return err
}
```

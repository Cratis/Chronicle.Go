```go
import (
    "slices"
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type TaggingUserLoggedIn struct {
    UserID     string    `json:"userId"`
    LoggedInAt time.Time `json:"loggedInAt"`
}

type TaggingUserAnalytics struct {
    ID                 string `json:"id" chronicle:"key"`
    LoginCount         int32  `json:"loginCount"`
    CriticalLoginCount int32  `json:"criticalLoginCount"`
}

type taggingUserAnalyticsReducer struct{}

// Apply reads the tags the event carries from its context.
func (taggingUserAnalyticsReducer) Apply(_ context.Context, _ TaggingUserLoggedIn, current *TaggingUserAnalytics, ec events.Context) (*TaggingUserAnalytics, error) {
    analytics := TaggingUserAnalytics{ID: string(ec.SourceID)}
    if current != nil {
        analytics = *current
    }
    critical := slices.Contains(ec.Tags, events.Tag("critical"))
    analytics.LoginCount++
    if critical {
        analytics.CriticalLoginCount++
    }
    return &analytics, nil
}

func registerTaggingUserAnalytics(registry *chronicle.Registry) (readmodels.Model[TaggingUserAnalytics], error) {
    if _, err := chronicle.RegisterEvent[TaggingUserLoggedIn](registry, events.WithID("tagging-user-logged-in")); err != nil {
        return readmodels.Model[TaggingUserAnalytics]{}, err
    }
    model, err := chronicle.RegisterReadModel[TaggingUserAnalytics](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[taggingUserAnalyticsReducer](registry, model, func() taggingUserAnalyticsReducer { return taggingUserAnalyticsReducer{} },
        reducers.WithID("tagging-user-analytics"))
}
```

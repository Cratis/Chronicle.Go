```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ConstantKeyPageViewed struct {
    PageURL string `json:"pageUrl"`
}

type ConstantKeyButtonClicked struct {
    ButtonID string `json:"buttonId"`
}

type ConstantKeyFormSubmitted struct {
    FormID string `json:"formId"`
}

type ConstantKeyEngagementMetrics struct {
    ID              string `json:"id" chronicle:"key"`
    PageViews       int32  `json:"pageViews"`
    ButtonClicks    int32  `json:"buttonClicks"`
    FormSubmissions int32  `json:"formSubmissions"`
}

func constantKeyEngagementMetrics(
    model readmodels.Model[ConstantKeyEngagementMetrics],
    viewed events.Type[ConstantKeyPageViewed],
    clicked events.Type[ConstantKeyButtonClicked],
    submitted events.Type[ConstantKeyFormSubmitted],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("constant-key-engagement-metrics", model)
    projections.From(builder, viewed, func(from *projections.FromBuilder[ConstantKeyEngagementMetrics, ConstantKeyPageViewed]) {
        projections.Count(from, projections.Path[ConstantKeyEngagementMetrics, int32]("pageViews"))
    }, projections.UsingConstantKey("metrics"))
    projections.From(builder, clicked, func(from *projections.FromBuilder[ConstantKeyEngagementMetrics, ConstantKeyButtonClicked]) {
        projections.Count(from, projections.Path[ConstantKeyEngagementMetrics, int32]("buttonClicks"))
    }, projections.UsingConstantKey("metrics"))
    projections.From(builder, submitted, func(from *projections.FromBuilder[ConstantKeyEngagementMetrics, ConstantKeyFormSubmitted]) {
        projections.Count(from, projections.Path[ConstantKeyEngagementMetrics, int32]("formSubmissions"))
    }, projections.UsingConstantKey("metrics"))
    return builder.Build()
}
```

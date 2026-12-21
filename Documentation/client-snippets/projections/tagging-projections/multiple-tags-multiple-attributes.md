```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type TgPr3Recorded struct {
    Key   string  `json:"key"`
    Value float64 `json:"value"`
}

type TgPr3View struct {
    ID    string  `json:"id" chronicle:"key"`
    Value float64 `json:"value"`
}

func tgPr3Projection(model readmodels.Model[TgPr3View], recorded events.Type[TgPr3Recorded]) (projections.Declaration, error) {
    // Labels make the projection easy to find. They do not affect which events it receives.
    builder := projections.NewBuilder("tg-pr3", model, projections.WithLabels("Analytics", "Compliance", "Auditing"))
    projections.From(builder, recorded, nil, projections.UsingKey(projections.Path[TgPr3Recorded, string]("key")))
    return builder.Build()
}
```

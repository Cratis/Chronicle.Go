```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type TgPr4Recorded struct {
    Key   string  `json:"key"`
    Value float64 `json:"value"`
}

type TgPr4View struct {
    ID    string  `json:"id" chronicle:"key"`
    Value float64 `json:"value"`
}

func tgPr4Projection(model readmodels.Model[TgPr4View], recorded events.Type[TgPr4Recorded]) (projections.Declaration, error) {
    // Labels make the projection easy to find. They do not affect which events it receives.
    builder := projections.NewBuilder("tg-pr4", model, projections.WithLabels("Analytics", "Reporting", "Executive"))
    projections.From(builder, recorded, nil, projections.UsingKey(projections.Path[TgPr4Recorded, string]("key")))
    return builder.Build()
}
```

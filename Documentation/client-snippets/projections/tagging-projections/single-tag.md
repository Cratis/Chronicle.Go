```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type TgPr1Recorded struct {
    Key   string  `json:"key"`
    Value float64 `json:"value"`
}

type TgPr1View struct {
    ID    string  `json:"id" chronicle:"key"`
    Value float64 `json:"value"`
}

func tgPr1Projection(model readmodels.Model[TgPr1View], recorded events.Type[TgPr1Recorded]) (projections.Declaration, error) {
    // Labels make the projection easy to find. They do not affect which events it receives.
    builder := projections.NewBuilder("tg-pr1", model, projections.WithLabels("Analytics"))
    projections.From(builder, recorded, nil, projections.UsingKey(projections.Path[TgPr1Recorded, string]("key")))
    return builder.Build()
}
```

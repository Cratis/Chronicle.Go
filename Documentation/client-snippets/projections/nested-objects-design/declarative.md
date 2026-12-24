```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NodDSliceCreated struct {
    Name string `json:"name"`
}

type NodDCommandSet struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NodDCommandCleared struct{}

type NodDCommandItem struct {
    Name   string `json:"name"`
    Schema string `json:"schema"`
}

type NodDSlice struct {
    ID      string           `json:"id" chronicle:"key"`
    Name    string           `json:"name"`
    Command *NodDCommandItem `json:"command"`
}

func nodDSlice(model readmodels.Model[NodDSlice], created events.Type[NodDSliceCreated], set events.Type[NodDCommandSet], cleared events.Type[NodDCommandCleared]) (projections.Declaration, error) {
    builder := projections.NewBuilder("nested-declarative", model)
    projections.From(builder, created, nil)
    projections.Nested(builder, projections.Path[NodDSlice, *NodDCommandItem]("command"), func(nested *projections.Builder[NodDCommandItem]) {
        projections.From(nested, set, nil)
    }, projections.ClearWith(cleared))
    return builder.Build()
}
```

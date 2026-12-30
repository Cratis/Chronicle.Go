```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ArchDeclItemAdded struct {
    Category string `json:"category"`
}

type ArchDeclSummary struct {
    ID       string `json:"id" chronicle:"key"`
    Category string `json:"category"`
    Count    int32  `json:"count"`
}

func archDeclSummary(model readmodels.Model[ArchDeclSummary], added events.Type[ArchDeclItemAdded]) (projections.Declaration, error) {
    builder := projections.NewBuilder("architecture-declarative", model)
    projections.From(builder, added, func(from *projections.FromBuilder[ArchDeclSummary, ArchDeclItemAdded]) {
        projections.Count(from, projections.Path[ArchDeclSummary, int32]("count"))
    }, projections.UsingKey(projections.Path[ArchDeclItemAdded, string]("category")))
    return builder.Build()
}
```

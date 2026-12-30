```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecSetOnceDocumentRevised struct {
    Title string `json:"title"`
}

type DecSetOnceDocument struct {
    ID            string    `json:"id" chronicle:"key"`
    OriginalTitle string    `json:"originalTitle"`
    Title         string    `json:"title"`
    CreatedBy     string    `json:"createdBy"`
    Created       time.Time `json:"created"`
    LastRevised   time.Time `json:"lastRevised"`
}

func decSetOnceDocument(
    model readmodels.Model[DecSetOnceDocument],
    documentRevised events.Type[DecSetOnceDocumentRevised],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("set-properties-set-once", model)
    projections.From(builder, documentRevised, func(from *projections.FromBuilder[DecSetOnceDocument, DecSetOnceDocumentRevised]) {
        projections.MapOnce(from, projections.Path[DecSetOnceDocument, string]("originalTitle"), projections.Path[DecSetOnceDocumentRevised, string]("title"))
        projections.Map(from, projections.Path[DecSetOnceDocument, string]("title"), projections.Path[DecSetOnceDocumentRevised, string]("title"))
        projections.CausedByOnce(from, projections.Path[DecSetOnceDocument, string]("createdBy"), projections.CausedBySubject)
        projections.ContextOnce(from, projections.Path[DecSetOnceDocument, time.Time]("created"), "occurred")
        projections.Context(from, projections.Path[DecSetOnceDocument, time.Time]("lastRevised"), "occurred")
    })
    return builder.Build()
}
```

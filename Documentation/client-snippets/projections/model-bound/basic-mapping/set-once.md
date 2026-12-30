```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbOnceDocumentRevisedForSetOnce struct {
    Title string `json:"title"`
}

type MbOnceSetOnceDocument struct {
    ID            string    `json:"id" chronicle:"key"`
    OriginalTitle string    `json:"originalTitle" chronicle:"set(MbOnceDocumentRevisedForSetOnce,from=title,once=true)"`
    Title         string    `json:"title" chronicle:"set(MbOnceDocumentRevisedForSetOnce)"`
    Created       time.Time `json:"created" chronicle:"context(MbOnceDocumentRevisedForSetOnce,from=occurred,once=true)"`
}

func registerMbOnceSetOnceDocument(registry *chronicle.Registry) (readmodels.Model[MbOnceSetOnceDocument], error) {
    if _, err := chronicle.RegisterEvent[MbOnceDocumentRevisedForSetOnce](registry, events.WithID("mb-once-document-revised-for-set-once")); err != nil {
        return readmodels.Model[MbOnceSetOnceDocument]{}, err
    }
    return chronicle.RegisterReadModel[MbOnceSetOnceDocument](registry)
}
```

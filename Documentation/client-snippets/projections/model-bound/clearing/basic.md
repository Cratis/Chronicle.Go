```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbClrBProjectNoted struct {
    Note string `json:"note"`
}

type MbClrBProjectNoteCleared struct{}

type MbClrBProjectNotes struct {
    ID   string  `json:"id" chronicle:"key"`
    Note *string `json:"note" chronicle:"clear(MbClrBProjectNoteCleared)"`
}

func registerMbClrBProjectNotes(registry *chronicle.Registry) (readmodels.Model[MbClrBProjectNotes], error) {
    projectNoted, err := chronicle.RegisterEvent[MbClrBProjectNoted](registry, events.WithID("mb-clr-b-project-noted"))
    if err != nil {
        return readmodels.Model[MbClrBProjectNotes]{}, err
    }
    _, err = chronicle.RegisterEvent[MbClrBProjectNoteCleared](registry, events.WithID("mb-clr-b-project-note-cleared"))
    if err != nil {
        return readmodels.Model[MbClrBProjectNotes]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbClrBProjectNotes](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(projectNoted)))
}
```

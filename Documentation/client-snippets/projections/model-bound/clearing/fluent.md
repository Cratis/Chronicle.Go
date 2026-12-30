```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbClrFNoted struct {
    Note string `json:"note"`
}

type MbClrFNoteCleared struct{}

type MbClrFSummarised struct {
    Headline string `json:"headline"`
    Note     string `json:"note"`
}

type MbClrFSummaryNoteCleared struct{}

type MbClrFTaskAdded struct {
    TaskID string `json:"taskId"`
    Title  string `json:"title"`
    Note   string `json:"note"`
}

type MbClrFTaskNoteCleared struct {
    TaskID string `json:"taskId"`
}

type MbClrFSummary struct {
    Headline string  `json:"headline"`
    Note     *string `json:"note"`
}

type MbClrFTask struct {
    ID    string  `json:"id" chronicle:"key"`
    Title string  `json:"title"`
    Note  *string `json:"note"`
}

type MbClrFProject struct {
    ID      string         `json:"id" chronicle:"key"`
    Note    *string        `json:"note"`
    Summary *MbClrFSummary `json:"summary"`
    Tasks   []MbClrFTask   `json:"tasks"`
}

func mbClrFProject(
    model readmodels.Model[MbClrFProject],
    noted events.Type[MbClrFNoted],
    noteCleared events.Type[MbClrFNoteCleared],
    summarised events.Type[MbClrFSummarised],
    summaryNoteCleared events.Type[MbClrFSummaryNoteCleared],
    taskAdded events.Type[MbClrFTaskAdded],
    taskNoteCleared events.Type[MbClrFTaskNoteCleared],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("clearing-fluent", model)
    projections.From(builder, noted, func(from *projections.FromBuilder[MbClrFProject, MbClrFNoted]) {
        projections.MapAs(from, projections.Path[MbClrFProject, *string]("note"), projections.Path[MbClrFNoted, string]("note"))
    })
    projections.From(builder, noteCleared, func(from *projections.FromBuilder[MbClrFProject, MbClrFNoteCleared]) {
        projections.Clear(from, projections.Path[MbClrFProject, *string]("note"))
    })
    projections.Nested(builder, projections.Path[MbClrFProject, *MbClrFSummary]("summary"), func(summary *projections.Builder[MbClrFSummary]) {
        projections.From(summary, summarised, func(from *projections.FromBuilder[MbClrFSummary, MbClrFSummarised]) {
            projections.Map(from, projections.Path[MbClrFSummary, string]("headline"), projections.Path[MbClrFSummarised, string]("headline"))
            projections.MapAs(from, projections.Path[MbClrFSummary, *string]("note"), projections.Path[MbClrFSummarised, string]("note"))
        })
        projections.From(summary, summaryNoteCleared, func(from *projections.FromBuilder[MbClrFSummary, MbClrFSummaryNoteCleared]) {
            projections.Clear(from, projections.Path[MbClrFSummary, *string]("note"))
        })
    })
    projections.Children(builder, projections.Path[MbClrFProject, []MbClrFTask]("tasks"), func(tasks *projections.Builder[MbClrFTask]) {
        projections.From(tasks, taskAdded, func(from *projections.FromBuilder[MbClrFTask, MbClrFTaskAdded]) {
            projections.Map(from, projections.Path[MbClrFTask, string]("title"), projections.Path[MbClrFTaskAdded, string]("title"))
            projections.MapAs(from, projections.Path[MbClrFTask, *string]("note"), projections.Path[MbClrFTaskAdded, string]("note"))
        }, projections.UsingKey(projections.Path[MbClrFTaskAdded, string]("taskId")))
        projections.From(tasks, taskNoteCleared, func(from *projections.FromBuilder[MbClrFTask, MbClrFTaskNoteCleared]) {
            projections.Clear(from, projections.Path[MbClrFTask, *string]("note"))
        }, projections.UsingKey(projections.Path[MbClrFTaskNoteCleared, string]("taskId")))
    }, projections.IdentifiedBy(projections.Path[MbClrFTask, string]("id")))
    return builder.Build()
}
```

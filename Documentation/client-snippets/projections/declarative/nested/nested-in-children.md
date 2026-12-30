```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NestedChildrenProjectCreated struct {
    Name string `json:"name"`
}

type NestedChildrenTaskAdded struct {
    TaskID string `json:"taskId"`
    Title  string `json:"title"`
}

type NestedChildrenTaskAssigned struct {
    TaskID string `json:"taskId"`
    Name   string `json:"name"`
    Email  string `json:"email"`
}

type NestedChildrenTaskUnassigned struct {
    TaskID string `json:"taskId"`
}

type NestedChildrenAssignee struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type NestedChildrenTask struct {
    TaskID   string                  `json:"taskId"`
    Title    string                  `json:"title"`
    Assignee *NestedChildrenAssignee `json:"assignee"`
}

type NestedChildrenProject struct {
    ID    string               `json:"id" chronicle:"key"`
    Name  string               `json:"name"`
    Tasks []NestedChildrenTask `json:"tasks"`
}

func nestedChildrenProject(
    model readmodels.Model[NestedChildrenProject],
    created events.Type[NestedChildrenProjectCreated],
    added events.Type[NestedChildrenTaskAdded],
    assigned events.Type[NestedChildrenTaskAssigned],
    unassigned events.Type[NestedChildrenTaskUnassigned],
) (projections.Declaration, error) {
    taskKey := projections.Path[NestedChildrenTask, string]("taskId")
    builder := projections.NewBuilder("nested-children-project", model)
    projections.From(builder, created, nil)
    projections.Children(builder, projections.Path[NestedChildrenProject, []NestedChildrenTask]("tasks"), func(tasks *projections.Builder[NestedChildrenTask]) {
        projections.From(tasks, added, nil, projections.UsingKey(projections.Path[NestedChildrenTaskAdded, string]("taskId")))
        projections.Nested(tasks, projections.Path[NestedChildrenTask, *NestedChildrenAssignee]("assignee"), func(assignee *projections.Builder[NestedChildrenAssignee]) {
            projections.From(assignee, assigned, nil, projections.UsingKey(projections.Path[NestedChildrenTaskAssigned, string]("taskId")))
        }, projections.ClearWith(unassigned))
    }, projections.IdentifiedBy(taskKey))
    return builder.Build()
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbNChildTaskAdded struct {
    TaskID string `json:"taskId"`
    Title  string `json:"title"`
}

type MbNChildTaskAssigned struct {
    TaskID string `json:"taskId"`
    Name   string `json:"name"`
    Email  string `json:"email"`
}

type MbNChildTaskUnassigned struct {
    TaskID string `json:"taskId"`
}

type MbNChildTaskAssignee struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type MbNChildProjectTask struct {
    TaskID   string                `json:"taskId" chronicle:"key"`
    Title    string                `json:"title"`
    Assignee *MbNChildTaskAssignee `json:"assignee" chronicle:"nested"`
}

type MbNChildProject struct {
    ID    string                `json:"id" chronicle:"key"`
    Name  string                `json:"name"`
    Tasks []MbNChildProjectTask `json:"tasks" chronicle:"children(MbNChildTaskAdded,key=taskId,identified-by=taskId)"`
}

func registerMbNChildProject(registry *chronicle.Registry) (readmodels.Model[MbNChildProject], error) {
    _, err := chronicle.RegisterEvent[MbNChildTaskAdded](registry, events.WithID("mb-n-child-task-added"))
    if err != nil {
        return readmodels.Model[MbNChildProject]{}, err
    }
    taskAssigned, err := chronicle.RegisterEvent[MbNChildTaskAssigned](registry, events.WithID("mb-n-child-task-assigned"))
    if err != nil {
        return readmodels.Model[MbNChildProject]{}, err
    }
    taskUnassigned, err := chronicle.RegisterEvent[MbNChildTaskUnassigned](registry, events.WithID("mb-n-child-task-unassigned"))
    if err != nil {
        return readmodels.Model[MbNChildProject]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbNChildProject](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.WithNodes(projections.Node[MbNChildTaskAssignee](
            projections.FromEvent(taskAssigned, projections.UsingKey(projections.Path[MbNChildTaskAssigned, string]("taskId"))),
            projections.ClearWith(taskUnassigned)))))
}
```

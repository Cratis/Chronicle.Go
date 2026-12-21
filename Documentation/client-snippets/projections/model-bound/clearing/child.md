```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbClrCTaskListStarted struct {
    Name string `json:"name"`
}

type MbClrCTaskAdded struct {
    ListID string `json:"listId"`
    TaskID string `json:"taskId"`
    Title  string `json:"title"`
    Due    string `json:"due"`
}

type MbClrCTaskDeferred struct {
    ListID string `json:"listId"`
    TaskID string `json:"taskId"`
}

type MbClrCTask struct {
    ID    string  `json:"id" chronicle:"key"`
    Title string  `json:"title" chronicle:"set(MbClrCTaskAdded,from=title)"`
    Due   *string `json:"due" chronicle:"set(MbClrCTaskAdded,from=due);clear(MbClrCTaskDeferred)"`
}

type MbClrCTaskList struct {
    ID    string       `json:"id" chronicle:"key"`
    Tasks []MbClrCTask `json:"tasks" chronicle:"children(MbClrCTaskAdded,key=taskId,parent-key=listId,identified-by=id)"`
}

func registerMbClrCTaskList(registry *chronicle.Registry) (readmodels.Model[MbClrCTaskList], error) {
    taskListStarted, err := chronicle.RegisterEvent[MbClrCTaskListStarted](registry, events.WithID("mb-clr-c-task-list-started"))
    if err != nil {
        return readmodels.Model[MbClrCTaskList]{}, err
    }
    _, err = chronicle.RegisterEvent[MbClrCTaskAdded](registry, events.WithID("mb-clr-c-task-added"))
    if err != nil {
        return readmodels.Model[MbClrCTaskList]{}, err
    }
    taskDeferred, err := chronicle.RegisterEvent[MbClrCTaskDeferred](registry, events.WithID("mb-clr-c-task-deferred"))
    if err != nil {
        return readmodels.Model[MbClrCTaskList]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbClrCTaskList](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(taskListStarted),
        projections.WithNodes(projections.Node[MbClrCTask](
            projections.FromEvent(taskDeferred, projections.UsingKey(projections.Path[MbClrCTaskDeferred, string]("taskId")), projections.UsingParentKey(projections.Path[MbClrCTaskDeferred, string]("listId")))))))
}
```

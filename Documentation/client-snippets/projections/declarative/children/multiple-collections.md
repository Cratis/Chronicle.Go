```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MultiCollectionsGroupCreated struct {
    Name string `json:"name"`
}

type MemberAddedToGroup struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type TaskAssignedToGroup struct {
    TaskID string `json:"taskId"`
    Title  string `json:"title"`
}

type MultiCollectionsMember struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type MultiCollectionsTask struct {
    TaskID string `json:"taskId"`
    Title  string `json:"title"`
}

type MultiCollectionsGroup struct {
    ID      string                   `json:"id" chronicle:"key"`
    Name    string                   `json:"name"`
    Members []MultiCollectionsMember `json:"members"`
    Tasks   []MultiCollectionsTask   `json:"tasks"`
}

func multiCollectionsGroup(
    model readmodels.Model[MultiCollectionsGroup],
    created events.Type[MultiCollectionsGroupCreated],
    memberAdded events.Type[MemberAddedToGroup],
    taskAssigned events.Type[TaskAssignedToGroup],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("multi-collections-group", model)
    projections.From(builder, created, nil)
    projections.Children(builder, projections.Path[MultiCollectionsGroup, []MultiCollectionsMember]("members"), func(members *projections.Builder[MultiCollectionsMember]) {
        projections.From(members, memberAdded, nil, projections.UsingKey(projections.Path[MemberAddedToGroup, string]("userId")))
    }, projections.IdentifiedBy(projections.Path[MultiCollectionsMember, string]("userId")))
    projections.Children(builder, projections.Path[MultiCollectionsGroup, []MultiCollectionsTask]("tasks"), func(tasks *projections.Builder[MultiCollectionsTask]) {
        projections.From(tasks, taskAssigned, nil, projections.UsingKey(projections.Path[TaskAssignedToGroup, string]("taskId")))
    }, projections.IdentifiedBy(projections.Path[MultiCollectionsTask, string]("taskId")))
    return builder.Build()
}
```

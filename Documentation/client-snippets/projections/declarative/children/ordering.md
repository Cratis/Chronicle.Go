```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type OrderingCommentPosted struct {
    CommentID string `json:"commentId"`
    Text      string `json:"text"`
}

type OrderingTaskAdded struct {
    TaskID   string `json:"taskId"`
    Title    string `json:"title"`
    Priority int32  `json:"priority"`
}

type OrderingComment struct {
    CommentID string `json:"commentId"`
    Text      string `json:"text"`
}

type OrderingTask struct {
    TaskID   string `json:"taskId"`
    Title    string `json:"title"`
    Priority int32  `json:"priority"`
}

type OrderingBoard struct {
    ID       string            `json:"id" chronicle:"key"`
    Comments []OrderingComment `json:"comments"`
    Tasks    []OrderingTask    `json:"tasks"`
}

func orderingBoard(
    model readmodels.Model[OrderingBoard],
    posted events.Type[OrderingCommentPosted],
    added events.Type[OrderingTaskAdded],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("ordering-board", model)
    projections.Children(builder, projections.Path[OrderingBoard, []OrderingComment]("comments"), func(comments *projections.Builder[OrderingComment]) {
        projections.From(comments, posted, nil, projections.UsingKey(projections.Path[OrderingCommentPosted, string]("commentId")))
    }, projections.IdentifiedBy(projections.Path[OrderingComment, string]("commentId")), projections.Prepend())
    projections.Children(builder, projections.Path[OrderingBoard, []OrderingTask]("tasks"), func(tasks *projections.Builder[OrderingTask]) {
        projections.From(tasks, added, nil, projections.UsingKey(projections.Path[OrderingTaskAdded, string]("taskId")))
    }, projections.IdentifiedBy(projections.Path[OrderingTask, string]("taskId")), projections.OrderByDescending(projections.Path[OrderingTask, int32]("priority")))
    return builder.Build()
}
```

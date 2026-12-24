```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChOrdCommentPostedForOrdering struct {
    CommentID string `json:"commentId"`
    Text      string `json:"text"`
}

type MbChOrdTaskAddedForOrdering struct {
    TaskID   string `json:"taskId"`
    Title    string `json:"title"`
    Priority int32  `json:"priority"`
}

type MbChOrdComment struct {
    ID   string `json:"id" chronicle:"key"`
    Text string `json:"text"`
}

type MbChOrdTask struct {
    ID       string `json:"id" chronicle:"key"`
    Title    string `json:"title"`
    Priority int32  `json:"priority"`
}

type MbChOrdBoard struct {
    ID       string           `json:"id" chronicle:"key"`
    Comments []MbChOrdComment `json:"comments" chronicle:"children(MbChOrdCommentPostedForOrdering,key=commentId,identified-by=id,prepend=true)"`
    Tasks    []MbChOrdTask    `json:"tasks" chronicle:"children(MbChOrdTaskAddedForOrdering,key=taskId,identified-by=id,order-by-descending=priority)"`
}

func registerMbChOrdBoard(registry *chronicle.Registry) (readmodels.Model[MbChOrdBoard], error) {
    _, err := chronicle.RegisterEvent[MbChOrdCommentPostedForOrdering](registry, events.WithID("mb-ch-ord-comment-posted-for-ordering"))
    if err != nil {
        return readmodels.Model[MbChOrdBoard]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChOrdTaskAddedForOrdering](registry, events.WithID("mb-ch-ord-task-added-for-ordering"))
    if err != nil {
        return readmodels.Model[MbChOrdBoard]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChOrdBoard](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

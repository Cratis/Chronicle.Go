```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type BorrowedBook struct {
    ID         string `json:"id" chronicle:"key"`
    MemberName string `json:"memberName"`
}

func registerBorrowedBook(
    registry *chronicle.Registry,
    borrowed events.Type[BookBorrowed],
    returned events.Type[BookReturned],
) (readmodels.Model[BorrowedBook], error) {
    model, err := chronicle.RegisterReadModel[BorrowedBook](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.BindEvent("borrowed", borrowed),
        projections.FromEvent(borrowed),
        projections.RemovedWith(returned)))
}
```

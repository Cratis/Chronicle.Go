```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

// Title and Isbn map by name from BookAdded; the tags declare the rest.
type Book struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      string  `json:"title"`
    Isbn       string  `json:"isbn"`
    OnLoan     bool    `json:"onLoan" chronicle:"value(@added,value=false);value(@borrowed,value=true);value(@returned,value=false)"`
    BorrowedBy *string `json:"borrowedBy" chronicle:"set(@borrowed,from=memberName)"`
}

func registerBook(
    registry *chronicle.Registry,
    added events.Type[BookAdded],
    borrowed events.Type[BookBorrowed],
    returned events.Type[BookReturned],
) (readmodels.Model[Book], error) {
    model, err := chronicle.RegisterReadModel[Book](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.BindEvent("added", added),
        projections.BindEvent("borrowed", borrowed),
        projections.BindEvent("returned", returned),
        projections.FromEvent(added)))
}
```

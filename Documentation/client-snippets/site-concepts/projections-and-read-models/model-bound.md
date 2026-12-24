```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

// Title and Isbn map by name from BookRegistered; the tags declare the rest.
type BookStatus struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      string  `json:"title"`
    Isbn       string  `json:"isbn"`
    IsBorrowed bool    `json:"isBorrowed" chronicle:"value(@registered,value=false);value(@borrowed,value=true);value(@returned,value=false)"`
    BorrowedBy *string `json:"borrowedBy" chronicle:"set(@borrowed,from=memberName);clear(@registered);clear(@returned)"`
}

func registerBookStatus(
    registry *chronicle.Registry,
    registered events.Type[BookRegistered],
    borrowed events.Type[BookBorrowed],
    returned events.Type[BookReturned],
) (readmodels.Model[BookStatus], error) {
    model, err := chronicle.RegisterReadModel[BookStatus](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.BindEvent("registered", registered),
        projections.BindEvent("borrowed", borrowed),
        projections.BindEvent("returned", returned),
        projections.FromEvent(registered)))
}
```

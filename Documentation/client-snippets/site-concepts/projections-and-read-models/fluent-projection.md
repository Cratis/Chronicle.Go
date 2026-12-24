```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

// The model carries no mapping tags: the builder holds every mapping.
type BookStatus struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      string  `json:"title"`
    Isbn       string  `json:"isbn"`
    IsBorrowed bool    `json:"isBorrowed"`
    BorrowedBy *string `json:"borrowedBy"`
}

func registerBookStatusProjection(
    registry *chronicle.Registry,
    registered events.Type[BookRegistered],
    borrowed events.Type[BookBorrowed],
    returned events.Type[BookReturned],
) (readmodels.Model[BookStatus], error) {
    model, err := chronicle.RegisterReadModel[BookStatus](registry)
    if err != nil {
        return model, err
    }

    id := projections.Path[BookStatus, string]("id")
    isBorrowed := projections.Path[BookStatus, bool]("isBorrowed")
    borrowedBy := projections.Path[BookStatus, *string]("borrowedBy")

    builder := projections.NewBuilder("book-status", model)
    projections.From(builder, registered, func(from *projections.FromBuilder[BookStatus, BookRegistered]) {
        projections.EventSourceID(from, id)
        projections.Map(from, projections.Path[BookStatus, string]("title"), projections.Path[BookRegistered, string]("title"))
        projections.Map(from, projections.Path[BookStatus, string]("isbn"), projections.Path[BookRegistered, string]("isbn"))
        projections.Value(from, isBorrowed, false)
        projections.Clear(from, borrowedBy)
    })
    projections.From(builder, borrowed, func(from *projections.FromBuilder[BookStatus, BookBorrowed]) {
        projections.EventSourceID(from, id)
        projections.Value(from, isBorrowed, true)
        projections.MapAs(from, borrowedBy, projections.Path[BookBorrowed, string]("memberName"))
    })
    projections.From(builder, returned, func(from *projections.FromBuilder[BookStatus, BookReturned]) {
        projections.EventSourceID(from, id)
        projections.Value(from, isBorrowed, false)
        projections.Clear(from, borrowedBy)
    })

    declaration, err := builder.Build()
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(declaration)
}
```

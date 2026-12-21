```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type GetStartedBorrowBookBorrowed struct {
    MemberName string `json:"memberName"`
}

type GetStartedBorrowBookReturned struct{}

type GetStartedBorrowedBook struct {
    ID         string `json:"id" chronicle:"key"`
    MemberName string `json:"memberName" chronicle:"set(GetStartedBorrowBookBorrowed)"`
}

func registerGetStartedBorrowedBook(registry *chronicle.Registry) (readmodels.Model[GetStartedBorrowedBook], error) {
    borrowed, err := chronicle.RegisterEvent[GetStartedBorrowBookBorrowed](registry, events.WithID("get-started-borrow-book-borrowed"))
    if err != nil {
        return readmodels.Model[GetStartedBorrowedBook]{}, err
    }
    returned, err := chronicle.RegisterEvent[GetStartedBorrowBookReturned](registry, events.WithID("get-started-borrow-book-returned"))
    if err != nil {
        return readmodels.Model[GetStartedBorrowedBook]{}, err
    }
    model, err := chronicle.RegisterReadModel[GetStartedBorrowedBook](registry)
    if err != nil {
        return model, err
    }
    // The instance exists from the moment the book is borrowed until it is returned.
    return model, registry.AddProjection(projections.ModelBound(model, projections.FromEvent(borrowed), projections.RemovedWith(returned)))
}
```

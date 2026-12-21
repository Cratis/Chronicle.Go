```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type CsRdBookRegistered struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

type CsRdBookBorrowed struct {
    MemberName string `json:"memberName"`
}

type CsRdBookReturned struct{}

type CsRdBookStatus struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      *string `json:"title"`
    Isbn       *string `json:"isbn"`
    IsBorrowed bool    `json:"isBorrowed"`
    BorrowedBy *string `json:"borrowedBy" chronicle:"pii"`
}

func registerCsRdBookStatus(registry *chronicle.Registry) (readmodels.Model[CsRdBookStatus], error) {
    if _, err := chronicle.RegisterEvent[CsRdBookRegistered](registry, events.WithID("choosing-style-reducer-book-registered")); err != nil {
        return readmodels.Model[CsRdBookStatus]{}, err
    }
    if _, err := chronicle.RegisterEvent[CsRdBookBorrowed](registry, events.WithID("choosing-style-reducer-book-borrowed")); err != nil {
        return readmodels.Model[CsRdBookStatus]{}, err
    }
    if _, err := chronicle.RegisterEvent[CsRdBookReturned](registry, events.WithID("choosing-style-reducer-book-returned")); err != nil {
        return readmodels.Model[CsRdBookStatus]{}, err
    }
    model, err := chronicle.RegisterReadModel[CsRdBookStatus](registry)
    if err != nil {
        return model, err
    }
    err = chronicle.RegisterReducerHandlers(registry, model, "choosing-style-book-status", []reducers.Handler{
        reducers.On(func(_ context.Context, event CsRdBookRegistered, _ *CsRdBookStatus, ec events.Context) (*CsRdBookStatus, error) {
            return &CsRdBookStatus{ID: string(ec.SourceID), Title: &event.Title, Isbn: &event.Isbn}, nil
        }),
        reducers.On(func(_ context.Context, event CsRdBookBorrowed, current *CsRdBookStatus, ec events.Context) (*CsRdBookStatus, error) {
            next := CsRdBookStatus{ID: string(ec.SourceID)}
            if current != nil {
                next = *current
            }
            next.IsBorrowed = true
            next.BorrowedBy = &event.MemberName
            return &next, nil
        }),
        reducers.On(func(_ context.Context, _ CsRdBookReturned, current *CsRdBookStatus, ec events.Context) (*CsRdBookStatus, error) {
            next := CsRdBookStatus{ID: string(ec.SourceID)}
            if current != nil {
                next = *current
            }
            next.IsBorrowed = false
            next.BorrowedBy = nil
            return &next, nil
        }),
    })
    return model, err
}
```

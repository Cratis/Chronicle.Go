```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type CsFlBookRegistered struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

type CsFlBookBorrowed struct {
    MemberName string `json:"memberName"`
}

type CsFlBookReturned struct{}

type CsFlBookStatus struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      *string `json:"title"`
    Isbn       *string `json:"isbn"`
    IsBorrowed bool    `json:"isBorrowed"`
    BorrowedBy *string `json:"borrowedBy" chronicle:"pii"`
}

func csFlBookStatus(model readmodels.Model[CsFlBookStatus], registered events.Type[CsFlBookRegistered], borrowed events.Type[CsFlBookBorrowed], returned events.Type[CsFlBookReturned]) (projections.Declaration, error) {
    id := projections.Path[CsFlBookStatus, string]("id")
    isBorrowed := projections.Path[CsFlBookStatus, bool]("isBorrowed")
    borrowedBy := projections.Path[CsFlBookStatus, *string]("borrowedBy")
    builder := projections.NewBuilder("choosing-style-fluent", model)
    projections.From(builder, registered, func(from *projections.FromBuilder[CsFlBookStatus, CsFlBookRegistered]) {
        projections.EventSourceID(from, id)
        projections.MapAs(from, projections.Path[CsFlBookStatus, *string]("title"), projections.Path[CsFlBookRegistered, string]("title"))
        projections.MapAs(from, projections.Path[CsFlBookStatus, *string]("isbn"), projections.Path[CsFlBookRegistered, string]("isbn"))
        projections.Value(from, isBorrowed, false)
        projections.Clear(from, borrowedBy)
    })
    projections.From(builder, borrowed, func(from *projections.FromBuilder[CsFlBookStatus, CsFlBookBorrowed]) {
        projections.EventSourceID(from, id)
        projections.Value(from, isBorrowed, true)
        projections.MapAs(from, borrowedBy, projections.Path[CsFlBookBorrowed, string]("memberName"))
    })
    projections.From(builder, returned, func(from *projections.FromBuilder[CsFlBookStatus, CsFlBookReturned]) {
        projections.EventSourceID(from, id)
        projections.Value(from, isBorrowed, false)
        projections.Clear(from, borrowedBy)
    })
    return builder.Build()
}
```

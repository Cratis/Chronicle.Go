```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type GetStartedBookAddedForModel struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

type GetStartedBookBorrowedForModel struct {
    MemberName string `json:"memberName"`
}

type GetStartedBookReturnedForModel struct{}

type GetStartedBook struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      string  `json:"title" chronicle:"set(GetStartedBookAddedForModel)"`
    Isbn       string  `json:"isbn" chronicle:"set(GetStartedBookAddedForModel)"`
    OnLoan     bool    `json:"onLoan" chronicle:"value(GetStartedBookAddedForModel,value=false);value(GetStartedBookBorrowedForModel,value=true);value(GetStartedBookReturnedForModel,value=false)"`
    BorrowedBy *string `json:"borrowedBy" chronicle:"set(GetStartedBookBorrowedForModel,from=memberName)"`
}

func registerGetStartedBook(registry *chronicle.Registry) (readmodels.Model[GetStartedBook], error) {
    if _, err := chronicle.RegisterEvent[GetStartedBookAddedForModel](registry, events.WithID("get-started-book-added-for-model")); err != nil {
        return readmodels.Model[GetStartedBook]{}, err
    }
    if _, err := chronicle.RegisterEvent[GetStartedBookBorrowedForModel](registry, events.WithID("get-started-book-borrowed-for-model")); err != nil {
        return readmodels.Model[GetStartedBook]{}, err
    }
    if _, err := chronicle.RegisterEvent[GetStartedBookReturnedForModel](registry, events.WithID("get-started-book-returned-for-model")); err != nil {
        return readmodels.Model[GetStartedBook]{}, err
    }
    return chronicle.RegisterReadModel[GetStartedBook](registry)
}
```

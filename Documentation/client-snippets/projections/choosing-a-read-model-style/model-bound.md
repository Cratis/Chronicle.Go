```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type CsMbBookRegistered struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

type CsMbBookBorrowed struct {
    MemberName string `json:"memberName"`
}

type CsMbBookReturned struct{}

type CsMbBookStatus struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      *string `json:"title" chronicle:"set(CsMbBookRegistered)"`
    Isbn       *string `json:"isbn" chronicle:"set(CsMbBookRegistered)"`
    IsBorrowed bool    `json:"isBorrowed" chronicle:"value(CsMbBookRegistered,value=false);value(CsMbBookBorrowed,value=true);value(CsMbBookReturned,value=false)"`
    BorrowedBy *string `json:"borrowedBy" chronicle:"pii;set(CsMbBookBorrowed,from=memberName);clear(CsMbBookRegistered);clear(CsMbBookReturned)"`
}

func registerCsMbBookStatus(registry *chronicle.Registry) (readmodels.Model[CsMbBookStatus], error) {
    _, err := chronicle.RegisterEvent[CsMbBookRegistered](registry, events.WithID("cs-mb-book-registered"))
    if err != nil {
        return readmodels.Model[CsMbBookStatus]{}, err
    }
    _, err = chronicle.RegisterEvent[CsMbBookBorrowed](registry, events.WithID("cs-mb-book-borrowed"))
    if err != nil {
        return readmodels.Model[CsMbBookStatus]{}, err
    }
    _, err = chronicle.RegisterEvent[CsMbBookReturned](registry, events.WithID("cs-mb-book-returned"))
    if err != nil {
        return readmodels.Model[CsMbBookStatus]{}, err
    }
    model, err := chronicle.RegisterReadModel[CsMbBookStatus](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

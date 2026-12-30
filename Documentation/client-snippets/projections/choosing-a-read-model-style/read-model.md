```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type CsBookStatus struct {
    ID         string  `json:"id" chronicle:"key"`
    Title      *string `json:"title"`
    Isbn       *string `json:"isbn"`
    IsBorrowed bool    `json:"isBorrowed"`
    BorrowedBy *string `json:"borrowedBy" chronicle:"pii"`
}

func registerChoosingStyleBookStatus(registry *chronicle.Registry) (readmodels.Model[CsBookStatus], error) {
    return chronicle.RegisterReadModel[CsBookStatus](registry)
}
```

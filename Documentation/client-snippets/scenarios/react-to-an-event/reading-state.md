```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "fmt"
)

type ScenariosReactBook struct {
    ID    string `json:"id" chronicle:"key"`
    Title string `json:"title"`
}
type ScenariosReactTitleBookReturned struct {
    Isbn string `json:"isbn"`
}

type ScenariosReactWaitlistNotifierWithTitle struct {
    store *chronicle.EventStore
    model readmodels.Model[ScenariosReactBook]
}

func (n *ScenariosReactWaitlistNotifierWithTitle) BookReturned(ctx context.Context, event ScenariosReactTitleBookReturned, ec events.Context) error {
    // Read the state the notification needs from the read model.
    book, err := readmodels.For(n.store.ReadModels(), n.model).Get(ctx, readmodels.Key(ec.SourceID))
    if err != nil {
        return err
    }
    fmt.Println("Notify the next member in line for", book.Value.Title)
    return nil
}
```

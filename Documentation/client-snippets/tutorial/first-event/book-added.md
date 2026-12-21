```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type BookAdded struct {
    Title string `json:"title"`
    Isbn  string `json:"isbn"`
}

func registerBookAdded(registry *chronicle.Registry) (events.Type[BookAdded], error) {
    return chronicle.RegisterEvent[BookAdded](registry, events.WithID("book-added"))
}
```

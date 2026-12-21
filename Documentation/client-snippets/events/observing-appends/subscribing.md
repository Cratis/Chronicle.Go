```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/eventsequences"
    "fmt"
)

type ObsFirstEvent struct {
    Data string `json:"data"`
}

func monitorAppends(store *chronicle.EventStore) (unsubscribe func()) {
    return store.EventLog().OnAppend(func(notification eventsequences.AppendNotification) {
        for _, appended := range notification.Events {
            fmt.Printf("Event appended at %v\n", appended.Position)
        }
    })
}
```

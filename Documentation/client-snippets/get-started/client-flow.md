```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
)

func clientFlow(ctx context.Context, client *chronicle.Client) error {
    store, err := client.EventStore(ctx, "ChronicleConsole")
    if err != nil {
        return err
    }
    result, err := store.EventLog().Append(ctx, "some-event-source", TestEvent{Message: "Hello world!"})
    if err != nil {
        return err
    }
    return result.Err()
}

type TestEvent struct {
    Message string `json:"message"`
}
```

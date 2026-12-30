```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "fmt"
)

func connect(ctx context.Context) error {
    // chronicle.WithDevelopmentDefaults points at the local development kernel on chronicle://localhost:35000.
    client, err := chronicle.Dial(ctx, chronicle.WithConnectionString("chronicle://localhost:35000"), chronicle.WithDevelopmentDefaults())
    if err != nil {
        return err
    }
    defer client.Close()

    store, err := client.EventStore(ctx, "Quickstart")
    if err != nil {
        return err
    }
    fmt.Println("Connected to event store:", store.Name())
    return nil
}
```

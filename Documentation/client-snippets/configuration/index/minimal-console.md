```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "fmt"
)

func connectMinimalConsole(ctx context.Context) error {
    client, err := chronicle.Dial(ctx, chronicle.WithDevelopmentDefaults())
    if err != nil {
        return err
    }
    defer client.Close()

    store, err := client.EventStore(ctx, "my-store")
    if err != nil {
        return err
    }
    fmt.Println("Connected to event store:", store.Name())
    return nil
}
```

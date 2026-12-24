```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "fmt"
)

type ObsAmFirstEvent struct {
    Data string `json:"data"`
}

type ObsAmSecondEvent struct {
    Data string `json:"data"`
}

func appendManyAndWait(ctx context.Context, store *chronicle.EventStore, source events.SourceID) error {
    appended, err := store.EventLog().AppendManyWithMetadata(ctx, source, []any{ObsAmFirstEvent{Data: "first"}, ObsAmSecondEvent{Data: "second"}})
    if err != nil {
        return err
    }
    // A failed append has nothing to wait for, and waiting on it reports success.
    if err := appended.Result().Err(); err != nil {
        return err
    }
    processed, err := appended.WaitForCompletion(ctx, store.Observers(), 0)
    if err != nil {
        return err
    }
    if !processed.IsSuccess() {
        return fmt.Errorf("processing incomplete: timed out=%t", processed.TimedOut())
    }
    return nil
}
```

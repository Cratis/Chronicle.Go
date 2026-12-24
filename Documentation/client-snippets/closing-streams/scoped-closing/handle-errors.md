```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "errors"
    "fmt"
)

func closeStream(ctx context.Context, store *chronicle.EventStore, streamType events.StreamType, streamID events.StreamID) (string, error) {
    position, err := store.EventLog().CompleteStream(ctx, streamType, streamID)
    switch {
    case err == nil:
        return fmt.Sprintf("Closed at %d", position), nil
    case errors.Is(err, eventsequences.StreamAlreadyCompleted):
        return "Already closed by an earlier manual close", nil
    case errors.Is(err, eventsequences.DefaultStreamCannotBeCompleted):
        return "The default stream cannot be closed on its own", nil
    default:
        return "", err
    }
}
```

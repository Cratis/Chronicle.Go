```go
import (
    "context"

    "github.com/cratis/chronicle.go/eventsequences"
)

func cancelTrial(ctx context.Context, eventLog *eventsequences.Sequence, vesselID string) (bool, error) {
    result, err := eventLog.CancelScheduledAppend(ctx, "trial:"+vesselID)
    if err != nil {
        return false, err
    }

    // Cancelled now or earlier: the event is guaranteed never to be appended by this schedule.
    // Delivered or delivering: it is too late.
    return result.IsCancelled(), nil
}
```

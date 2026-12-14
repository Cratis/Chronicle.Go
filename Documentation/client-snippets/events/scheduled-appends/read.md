```go
import (
    "context"
    "fmt"

    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

func reportTrial(ctx context.Context, eventLog *eventsequences.Sequence, vesselID string) error {
    one, found, err := eventLog.GetScheduledAppend(ctx, "trial:"+vesselID)
    if err != nil {
        return err
    }
    if found && one.State == eventsequences.ScheduleFailed {
        fmt.Printf("%s failed after %d attempts: %s\n", one.Key, one.Attempts, one.LastError)
    }

    pending, err := eventLog.GetScheduledAppends(ctx, eventsequences.ScheduledAppendsQuery{SourceID: events.SourceID(vesselID), State: eventsequences.SchedulePending})
    if err != nil {
        return err
    }
    for _, schedule := range pending {
        fmt.Printf("%s is due %s\n", schedule.Key, schedule.Due)
    }
    return nil
}
```

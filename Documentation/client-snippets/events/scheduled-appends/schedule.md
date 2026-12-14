```go
import (
    "context"
    "errors"
    "fmt"
    "time"

    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/internal/faults"
)

type TrialEnded struct {
    EndsAt string `json:"endsAt"`
}

func grantTrial(ctx context.Context, eventLog *eventsequences.Sequence, vesselID string, days int) error {
    endsAt := time.Now().UTC().AddDate(0, 0, days)

    // The key comes from the business meaning. Granting again replaces the pending schedule.
    result, err := eventLog.ScheduleAppend(ctx, "trial:"+vesselID, endsAt, events.SourceID(vesselID), TrialEnded{EndsAt: endsAt.Format(time.RFC3339)})
    if errors.Is(err, faults.ErrUnsupported) {
        return err // The connected kernel is too old; nothing was sent.
    }
    if err != nil {
        return err
    }
    if result.Status == eventsequences.ScheduleRejected {
        return fmt.Errorf("not scheduled: %v", result.Errors)
    }
    return nil
}
```

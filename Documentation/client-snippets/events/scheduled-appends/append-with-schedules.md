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

type TrialGrantedWithEnd struct {
    Days int `json:"days"`
}

type TrialExpiredWithEnd struct {
    EndsAt string `json:"endsAt"`
}

func grantTrialWithEnd(ctx context.Context, eventLog *eventsequences.Sequence, vesselID string, days int) error {
    endsAt := time.Now().UTC().AddDate(0, 0, days)
    source := events.SourceID(vesselID)

    // Both are committed together: nothing is appended or scheduled unless this commits.
    result, err := eventLog.AppendBatchWithSchedules(ctx,
        []eventsequences.Entry{{Source: source, Event: TrialGrantedWithEnd{Days: days}}},
        []eventsequences.ScheduledEntry{{
            // The key comes from the business meaning. Granting again replaces the pending end.
            Key: "trial:" + vesselID, Due: endsAt,
            Entry: eventsequences.Entry{Source: source, Event: TrialExpiredWithEnd{EndsAt: endsAt.Format(time.RFC3339)}},
        }})
    if errors.Is(err, faults.ErrUnsupported) {
        return err // The connected kernel is too old; nothing was sent.
    }
    if err != nil {
        return err
    }
    if result.Disposition != eventsequences.Committed {
        return fmt.Errorf("nothing was appended or scheduled: %v", result.Errors)
    }
    return nil
}
```

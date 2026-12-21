```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type EvCc6MonthlyReportGenerated struct {
    Month string `json:"month"`
}

func generateMonthlyReport(ctx context.Context, store *chronicle.EventStore, accountID events.SourceID, month time.Time) error {
    monthKey := month.Format("2006-01")
    streamType := events.StreamType("Reporting")
    streamID := events.StreamID(monthKey)
    scope := eventsequences.Scope{
        Expectation: eventsequences.Exact(5),
        Filter:      eventsequences.ScopeFilter{SourceID: &accountID, StreamType: &streamType, StreamID: &streamID},
    }
    _, err := store.EventLog().AppendWithMetadata(ctx, accountID, EvCc6MonthlyReportGenerated{Month: monthKey},
        eventsequences.WithScope(scope),
        eventsequences.WithRoute(eventsequences.Route{StreamType: streamType, StreamID: streamID}))
    return err
}
```

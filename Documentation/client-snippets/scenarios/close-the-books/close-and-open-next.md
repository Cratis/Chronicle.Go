```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "errors"
)

type CloseTheBooksBooksClosed struct {
    Period         string  `json:"period"`
    ClosingBalance float64 `json:"closingBalance"`
}

type CloseTheBooksPeriodOpened struct {
    Period         string  `json:"period"`
    OpeningBalance float64 `json:"openingBalance"`
}

func closeApril(ctx context.Context, store *chronicle.EventStore, ledgerID events.SourceID, closingBalance float64) error {
    // Close the stream for April, then open May with the carried balance.
    if _, err := store.EventLog().CompleteStream(ctx, "ledger", "2026-04"); err != nil && !errors.Is(err, eventsequences.StreamAlreadyCompleted) {
        return err
    }
    result, err := store.EventLog().AppendWithMetadata(ctx, ledgerID, CloseTheBooksPeriodOpened{Period: "2026-05", OpeningBalance: closingBalance},
        eventsequences.WithRoute(eventsequences.Route{StreamType: "ledger", StreamID: "2026-05"}))
    if err != nil {
        return err
    }
    return result.Result().Err()
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/constraints"
    "errors"
)

type CloseTheBooksEntryPosted struct {
    Period string  `json:"period"`
    Amount float64 `json:"amount"`
}

type CloseTheBooksCurrentPeriod interface {
    For(ctx context.Context, ledgerID events.SourceID) (string, error)
}

func post(ctx context.Context, store *chronicle.EventStore, currentPeriod CloseTheBooksCurrentPeriod, ledgerID events.SourceID, amount float64) error {
    for attempt := 0; attempt < 3; attempt++ {
        period, err := currentPeriod.For(ctx, ledgerID)
        if err != nil {
            return err
        }
        result, err := store.EventLog().AppendWithMetadata(ctx, ledgerID, CloseTheBooksEntryPosted{Period: period, Amount: amount},
            eventsequences.WithRoute(eventsequences.Route{StreamType: "ledger", StreamID: events.StreamID(period)}))
        if err != nil {
            return err
        }
        closed := false
        for _, violation := range result.Result().ConstraintViolations {
            closed = closed || violation.Type == constraints.StreamClosed
        }
        if !closed {
            return result.Result().Err()
        }
        // The period was closed under us: read the new current period and post there instead.
    }
    return errors.New("the ledger kept closing; giving up")
}
```

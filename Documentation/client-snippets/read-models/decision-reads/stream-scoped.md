```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/eventsequences"
    "errors"
    "github.com/cratis/chronicle.go/transactions"
)

type StreamOrderPlaced struct {
    Status string `json:"status"`
}

type StreamOrderEligibility struct {
    ID     string `json:"id" chronicle:"key"`
    Status string `json:"status" chronicle:"set(StreamOrderPlaced)"`
}

// The read model is keyed by the order's event source. The decision read protects that source's history;
// scope the appended event to the stream the decision is about.
func placeOrder(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[StreamOrderEligibility], orderID events.SourceID) error {
    unit, owner, err := transactions.Begin(ctx, store.EventLog())
    if err != nil {
        return err
    }
    defer func() { err = errors.Join(err, owner.Rollback()) }()

    read, err := readmodels.DecisionsFor(store.ReadModels(), model).GetDetached(ctx, readmodels.Key(orderID))
    if err != nil {
        return err
    }
    if err := unit.Enroll(read.Token); err != nil {
        return err
    }
    // Make the decision using read.Instance, including the absent case.
    if err := unit.Stage(ctx, []eventsequences.Entry{{
        Source: orderID,
        Event:  StreamOrderPlaced{Status: "placed"},
        Route:  eventsequences.Route{StreamType: "orders", StreamID: "checkout"},
    }}); err != nil {
        return err
    }
    result, err := owner.Commit(ctx)
    if err != nil {
        return err
    }
    return result.Err()
}
```

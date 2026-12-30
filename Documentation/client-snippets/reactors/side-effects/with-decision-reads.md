```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/eventsequences"
    "github.com/cratis/chronicle.go/transactions"
)

type DecisionReadsReservationConfirmed struct {
    Isbn string `json:"isbn"`
}

type DecisionReadsBookReserved struct {
    Isbn string `json:"isbn"`
}

type DecisionReadsBookInventory struct {
    ID      string `json:"id" chronicle:"key"`
    InStock int32  `json:"inStock"`
}

type DecisionReadsReservationReactor struct {
    store *chronicle.EventStore
    model readmodels.Model[DecisionReadsBookInventory]
}

func (r *DecisionReadsReservationReactor) BookReserved(ctx context.Context, event DecisionReadsBookReserved) error {
    unit, owner, err := transactions.Begin(ctx, r.store.EventLog())
    if err != nil {
        return err
    }
    defer func() { _ = owner.Rollback() }()

    read, err := readmodels.DecisionsFor(r.store.ReadModels(), r.model).GetDetached(ctx, readmodels.Key(event.Isbn))
    if err != nil {
        return err
    }
    if err := unit.Enroll(read.Token); err != nil {
        return err
    }
    if read.Instance.Value.InStock <= 0 {
        return nil
    }
    if err := unit.Stage(ctx, []eventsequences.Entry{{Source: events.SourceID(event.Isbn), Event: DecisionReadsReservationConfirmed{Isbn: event.Isbn}}}); err != nil {
        return err
    }
    result, err := owner.Commit(ctx)
    if err != nil {
        return err
    }
    return result.Err()
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
)

type SeCBookReserved struct {
    MemberID string `json:"memberId"`
    Isbn     string `json:"isbn"`
}

type SeCMemberActivityRecorded struct {
    Isbn string `json:"isbn"`
}

type SeCStockDecreased struct {
    Isbn     string `json:"isbn"`
    Quantity int32  `json:"quantity"`
}

func registerSeCReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SeCBookReserved](registry, events.WithID("se-c-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeCMemberActivityRecorded](registry, events.WithID("se-c-member-activity-recorded")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeCStockDecreased](registry, events.WithID("se-c-stock-decreased")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "reservation-fan-out", []reactors.Handler{
        reactors.Returning(func(ctx context.Context, event SeCBookReserved) ([]eventsequences.Entry, error) {
            return []eventsequences.Entry{
                {Source: events.SourceID(event.MemberID), Event: SeCMemberActivityRecorded{Isbn: event.Isbn}},
                {Source: events.SourceID(event.Isbn), Event: SeCStockDecreased{Isbn: event.Isbn, Quantity: 1}},
            }, nil
        }),
    })
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
)

type SeDBookReserved struct {
    MemberID string `json:"memberId"`
    Isbn     string `json:"isbn"`
}

type SeDMemberActivityRecorded struct {
    Isbn string `json:"isbn"`
}

func registerSeDReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SeDBookReserved](registry, events.WithID("se-d-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeDMemberActivityRecorded](registry, events.WithID("se-d-member-activity-recorded")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "reservation", []reactors.Handler{
        reactors.Returning(func(ctx context.Context, event SeDBookReserved) (eventsequences.Entry, error) {
            return eventsequences.Entry{Source: events.SourceID(event.MemberID), Event: SeDMemberActivityRecorded{Isbn: event.Isbn}}, nil
        }),
    })
}
```

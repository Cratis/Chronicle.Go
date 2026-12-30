```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/eventsequences"
)

type SeFBookReserved struct {
    MemberID string `json:"memberId"`
    Isbn     string `json:"isbn"`
}

type SeFActivityLogged struct {
    Isbn string `json:"isbn"`
}

type SeFMemberActivityRecorded struct {
    Isbn string `json:"isbn"`
}

func registerSeFReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SeFBookReserved](registry, events.WithID("se-f-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeFActivityLogged](registry, events.WithID("se-f-activity-logged")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeFMemberActivityRecorded](registry, events.WithID("se-f-member-activity-recorded")); err != nil {
        return err
    }
    return chronicle.RegisterReactorHandlers(registry, "mixed-side-effects", []reactors.Handler{
        reactors.Returning(func(ctx context.Context, event SeFBookReserved) ([]any, error) {
            return []any{
                SeFActivityLogged{Isbn: event.Isbn},
                eventsequences.Entry{Source: events.SourceID(event.MemberID), Event: SeFMemberActivityRecorded{Isbn: event.Isbn}},
            }, nil
        }),
    })
}
```

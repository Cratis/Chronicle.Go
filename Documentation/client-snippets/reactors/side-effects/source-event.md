```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type SeKBookReserved struct {
    MemberID string `json:"memberId"`
    Isbn     string `json:"isbn"`
}

type SeKMemberActivityRecorded struct {
    Isbn string `json:"isbn"`
}

type SeKReservations struct{}

// A bare returned event goes to the changed source; return an Entry to choose the source yourself.
func (*SeKReservations) BookReserved(event SeKBookReserved) eventsequences.Entry {
    return eventsequences.Entry{Source: events.SourceID(event.MemberID), Event: SeKMemberActivityRecorded{Isbn: event.Isbn}}
}

func registerSeKReservations(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SeKBookReserved](registry, events.WithID("se-k-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeKMemberActivityRecorded](registry, events.WithID("se-k-member-activity-recorded")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SeKReservations](registry, func() *SeKReservations { return &SeKReservations{} })
}
```

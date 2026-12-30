```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type SeLBookReserved struct {
    MemberID string `json:"memberId"`
    Isbn     string `json:"isbn"`
}

type SeLReservationConfirmed struct {
    Isbn string `json:"isbn"`
}

type SeLReservationConfirmationReactor struct{}

func (*SeLReservationConfirmationReactor) BookReserved(event SeLBookReserved, ec events.Context) eventsequences.EventsWithConcurrencyScopes {
    source := ec.SourceID
    return eventsequences.EventsWithConcurrencyScopes{
        Events: []eventsequences.Entry{{Source: source, Event: SeLReservationConfirmed{Isbn: event.Isbn}}},
        Scopes: []eventsequences.LabeledScope{{
            Label: "reservation",
            Scope: eventsequences.Scope{Expectation: eventsequences.NoMatchingEvent(), Filter: eventsequences.ScopeFilter{SourceID: &source}},
        }},
    }
}

func registerSeLReservationConfirmationReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[SeLBookReserved](registry, events.WithID("se-l-book-reserved")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeLReservationConfirmed](registry, events.WithID("se-l-reservation-confirmed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SeLReservationConfirmationReactor](registry, func() *SeLReservationConfirmationReactor { return &SeLReservationConfirmationReactor{} })
}
```

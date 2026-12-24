```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type TrsFBookingCancelled struct {
    BookingID string `json:"bookingId"`
}

type TrsFNotificationRequested struct {
    Message string `json:"message"`
}

type TrsFReactor struct{}

func (*TrsFReactor) BookingCancelled(event TrsFBookingCancelled) TrsFNotificationRequested {
    // Collaborators are plain fields of the reactor; build it with them in the registered factory.
    return TrsFNotificationRequested{Message: "Booking " + event.BookingID + " was cancelled."}
}

func TestTrsF(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[TrsFBookingCancelled](registry, events.WithID("trs-f-booking-cancelled")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[TrsFNotificationRequested](registry, events.WithID("trs-f-notification-requested")); err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReactor[*TrsFReactor](registry, func() *TrsFReactor { return &TrsFReactor{} }); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReactorScenario[*TrsFReactor](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()
    if err := scenario.Given(ctx, "booking-1", TrsFBookingCancelled{BookingID: "booking-1"}); err != nil {
        t.Fatal(err)
    }
    chronicletest.ShouldHaveProduced[TrsFNotificationRequested](t, scenario.Produced(),
        func(notification TrsFNotificationRequested) bool { return notification.Message == "Booking booking-1 was cancelled." })
}
```

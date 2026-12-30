```go
import (
    "testing"
)

type TrpPureVibeCancelled struct{}

type TrpPureCreateNotification struct {
    Host string `json:"host"`
}

type TrpPureVibeAttendees struct {
    Host string `json:"host"`
}

// The reactor returns the command as a side effect, so its logic is a pure function of (event, read model):
// no event log or command executor is injected.
func cancellation(_ TrpPureVibeCancelled, attendees TrpPureVibeAttendees) TrpPureCreateNotification {
    return TrpPureCreateNotification{Host: attendees.Host}
}

func TestTrpPure(t *testing.T) {
    command := cancellation(TrpPureVibeCancelled{}, TrpPureVibeAttendees{Host: "Ada"})
    if command.Host != "Ada" {
        t.Fatalf("host = %q", command.Host)
    }
}
```

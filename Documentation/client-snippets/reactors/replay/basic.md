```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "fmt"
)

type RgFOrderPlaced struct {
    OrderID string `json:"orderId"`
}

type RgFReplayAwareOrderReactor struct{}

func (*RgFReplayAwareOrderReactor) SendConfirmation(event RgFOrderPlaced) {
    // Runs as the event happens.
    fmt.Println("Confirm", event.OrderID)
}

func (*RgFReplayAwareOrderReactor) RebuildProjectionCache(event RgFOrderPlaced) {
    // Runs instead of SendConfirmation while the observer is replaying.
    fmt.Println("Rebuild cache for", event.OrderID)
}

func registerRgFReplayAwareOrderReactor(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[RgFOrderPlaced](registry, events.WithID("rg-f-order-placed")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RgFReplayAwareOrderReactor](registry, func() *RgFReplayAwareOrderReactor { return &RgFReplayAwareOrderReactor{} },
        reactors.Replay("RebuildProjectionCache"))
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type SeIOrderPlaced struct {
    OrderID string `json:"orderId"`
}

type SeIOrderAudited struct {
    OrderID string `json:"orderId"`
}

type SeIOrderReactor struct {
    userID string
}

// GetSubject overrides the subject of bare returned events.
func (r *SeIOrderReactor) GetSubject() *events.Subject {
    subject := events.Subject(r.userID)
    return &subject
}

func (*SeIOrderReactor) OrderPlaced(event SeIOrderPlaced) SeIOrderAudited {
    return SeIOrderAudited{OrderID: event.OrderID}
}

func registerSeIOrderReactor(registry *chronicle.Registry, userID string) error {
    if _, err := chronicle.RegisterEvent[SeIOrderPlaced](registry, events.WithID("se-i-order-placed")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[SeIOrderAudited](registry, events.WithID("se-i-order-audited")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*SeIOrderReactor](registry, func() *SeIOrderReactor { return &SeIOrderReactor{userID: userID} })
}
```

```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reactors"
    "github.com/cratis/chronicle.go/observation"
    "errors"
    "slices"
)

type RbPParcelShipped struct {
    TrackingNumber string `json:"trackingNumber"`
}

type RbPCarrier interface {
    Register(ctx context.Context, trackingNumbers []string) (rejected []string, err error)
}

type RbPParcelTracking struct {
    carrier RbPCarrier
}

func (p *RbPParcelTracking) Register(ctx context.Context, batch *observation.EventBatch) error {
    var numbers []string
    for _, item := range batch.All() {
        numbers = append(numbers, item.Event.(RbPParcelShipped).TrackingNumber)
    }
    rejected, err := p.carrier.Register(ctx, numbers)
    if err != nil {
        return err
    }
    for _, item := range batch.All() {
        if slices.Contains(rejected, item.Event.(RbPParcelShipped).TrackingNumber) {
            if err := batch.Fail(item.Context.SourceID, errors.New("the carrier rejected the parcel")); err != nil {
                return err
            }
        }
    }
    return nil
}

func registerRbPParcelTracking(registry *chronicle.Registry, carrier RbPCarrier) error {
    if _, err := chronicle.RegisterEvent[RbPParcelShipped](registry, events.WithID("rbp-parcel-shipped")); err != nil {
        return err
    }
    return chronicle.RegisterReactor[*RbPParcelTracking](registry, func() *RbPParcelTracking { return &RbPParcelTracking{carrier: carrier} },
        reactors.WithBatchMethod("Register", observation.Observes[RbPParcelShipped]()))
}
```

```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EsBShipmentDispatched struct {
    TrackingNumber string `json:"trackingNumber"`
    Carrier        string `json:"carrier"`
}

type EsBShipmentSummary struct {
    ID             string    `json:"id" chronicle:"key"`
    TrackingNumber string    `json:"trackingNumber"`
    Carrier        string    `json:"carrier"`
    DispatchedAt   time.Time `json:"dispatchedAt"`
}

type esBShipmentSummaryReducer struct{}

func (esBShipmentSummaryReducer) ShipmentDispatched(event EsBShipmentDispatched, cur *EsBShipmentSummary, ec events.Context) *EsBShipmentSummary {
    next := EsBShipmentSummary{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.TrackingNumber = event.TrackingNumber
    next.Carrier = event.Carrier
    next.DispatchedAt = ec.Occurred
    return &next
}

func registerEsBShipmentSummary(registry *chronicle.Registry) (readmodels.Model[EsBShipmentSummary], error) {
    if _, err := chronicle.RegisterEvent[EsBShipmentDispatched](registry, events.WithID("es-b-shipment-dispatched")); err != nil {
        return readmodels.Model[EsBShipmentSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[EsBShipmentSummary](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[esBShipmentSummaryReducer](registry, model, func() esBShipmentSummaryReducer { return esBShipmentSummaryReducer{} },
        reducers.WithEventSequence("fulfillment-events"))
}
```

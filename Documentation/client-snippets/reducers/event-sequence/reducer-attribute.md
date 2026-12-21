```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type EsCShipmentDispatched struct {
    TrackingNumber string `json:"trackingNumber"`
    Carrier        string `json:"carrier"`
}

type EsCShipmentSummary struct {
    ID             string    `json:"id" chronicle:"key"`
    TrackingNumber string    `json:"trackingNumber"`
    Carrier        string    `json:"carrier"`
    DispatchedAt   time.Time `json:"dispatchedAt"`
}

type esCShipmentSummaryReducer struct{}

func (esCShipmentSummaryReducer) ShipmentDispatched(event EsCShipmentDispatched, cur *EsCShipmentSummary, ec events.Context) *EsCShipmentSummary {
    next := EsCShipmentSummary{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.TrackingNumber = event.TrackingNumber
    next.Carrier = event.Carrier
    next.DispatchedAt = ec.Occurred
    return &next
}

func registerEsCShipmentSummary(registry *chronicle.Registry) (readmodels.Model[EsCShipmentSummary], error) {
    if _, err := chronicle.RegisterEvent[EsCShipmentDispatched](registry, events.WithID("es-c-shipment-dispatched")); err != nil {
        return readmodels.Model[EsCShipmentSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[EsCShipmentSummary](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[esCShipmentSummaryReducer](registry, model, func() esCShipmentSummaryReducer { return esCShipmentSummaryReducer{} },
        reducers.WithID("shipment-summary"),
        reducers.WithEventSequence("fulfillment-events"))
}
```

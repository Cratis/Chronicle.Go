```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type ExAShipmentDispatched struct {
    OrderID        string `json:"orderId"`
    TrackingNumber string `json:"trackingNumber"`
}

type ExAFulfillmentStatus struct {
    ID             string `json:"id" chronicle:"key"`
    Status         string `json:"status"`
    TrackingNumber string `json:"trackingNumber"`
}

type exAFulfillmentStatusReducer struct{}

func (exAFulfillmentStatusReducer) ShipmentDispatched(event ExAShipmentDispatched, cur *ExAFulfillmentStatus, ec events.Context) *ExAFulfillmentStatus {
    next := ExAFulfillmentStatus{ID: string(ec.SourceID)}
    if cur != nil {
        next = *cur
    }
    next.Status = "Dispatched"
    next.TrackingNumber = event.TrackingNumber
    return &next
}

func registerExAFulfillmentStatus(registry *chronicle.Registry) (readmodels.Model[ExAFulfillmentStatus], error) {
    if _, err := chronicle.RegisterEvent[ExAShipmentDispatched](registry, events.WithID("ex-a-shipment-dispatched"), events.WithSourceStore("fulfillment-service")); err != nil {
        return readmodels.Model[ExAFulfillmentStatus]{}, err
    }
    model, err := chronicle.RegisterReadModel[ExAFulfillmentStatus](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[exAFulfillmentStatusReducer](registry, model, func() exAFulfillmentStatusReducer { return exAFulfillmentStatusReducer{} },
        reducers.WithID("fulfillment-status"))
}
```

```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type SubscriptionsImplicitProjShipmentDispatched struct {
    TrackingNumber string `json:"trackingNumber"`
}

type SubscriptionsImplicitProjShipmentFailed struct {
    Reason string `json:"reason"`
}

type SubscriptionsImplicitFulfillmentReadModel struct {
    ID             string `json:"id" chronicle:"key"`
    TrackingNumber string `json:"trackingNumber"`
    Status         string `json:"status"`
}

func subscriptionsImplicitFulfillmentProjection(model readmodels.Model[SubscriptionsImplicitFulfillmentReadModel], dispatched events.Type[SubscriptionsImplicitProjShipmentDispatched], failed events.Type[SubscriptionsImplicitProjShipmentFailed]) (projections.Declaration, error) {
    builder := projections.NewBuilder("implicit-fulfillment", model)
    projections.From(builder, dispatched, func(from *projections.FromBuilder[SubscriptionsImplicitFulfillmentReadModel, SubscriptionsImplicitProjShipmentDispatched]) {
        projections.Value(from, projections.Path[SubscriptionsImplicitFulfillmentReadModel, string]("status"), "Dispatched")
    })
    projections.From(builder, failed, func(from *projections.FromBuilder[SubscriptionsImplicitFulfillmentReadModel, SubscriptionsImplicitProjShipmentFailed]) {
        projections.Value(from, projections.Path[SubscriptionsImplicitFulfillmentReadModel, string]("status"), "Failed")
    })
    return builder.Build()
}
```

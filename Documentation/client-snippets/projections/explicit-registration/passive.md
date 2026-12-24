```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type ExRgPShipmentDispatched struct {
    Carrier string `json:"carrier"`
}

type ExRgPShipmentState struct {
    ID      string `json:"id" chronicle:"key"`
    Carrier string `json:"carrier"`
}

// A passive projection is never materialized: each read computes the instance from its events.
// Passive projections are declared at startup in the registry, not registered at runtime.
func shipmentState(registry *chronicle.Registry) (readmodels.Model[ExRgPShipmentState], error) {
    dispatched, err := chronicle.RegisterEvent[ExRgPShipmentDispatched](registry, events.WithID("shipment-dispatched"))
    if err != nil {
        return readmodels.Model[ExRgPShipmentState]{}, err
    }
    model, err := chronicle.RegisterReadModel[ExRgPShipmentState](registry)
    if err != nil {
        return model, err
    }
    builder := projections.NewBuilder("shipment-state", model, projections.Passive())
    projections.From(builder, dispatched, nil)
    declaration, err := builder.Build()
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(declaration)
}
```

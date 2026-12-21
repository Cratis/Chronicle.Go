```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCK3MUserRegistered struct{}

type MbCK3MOrderPlacedGlobal struct{}

type MbCK3MUserDashboard struct {
    UserID              string `json:"userId" chronicle:"key"`
    Name                string `json:"name"`
    PlatformTotalOrders int32  `json:"platformTotalOrders" chronicle:"count(MbCK3MOrderPlacedGlobal,key=value(\"global-stats\"))"`
}

func registerMbCK3MUserDashboard(registry *chronicle.Registry) (readmodels.Model[MbCK3MUserDashboard], error) {
    userRegistered, err := chronicle.RegisterEvent[MbCK3MUserRegistered](registry, events.WithID("mb-c-k3-m-user-registered"))
    if err != nil {
        return readmodels.Model[MbCK3MUserDashboard]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCK3MOrderPlacedGlobal](registry, events.WithID("mb-c-k3-m-order-placed-global"))
    if err != nil {
        return readmodels.Model[MbCK3MUserDashboard]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCK3MUserDashboard](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(userRegistered)))
}
```

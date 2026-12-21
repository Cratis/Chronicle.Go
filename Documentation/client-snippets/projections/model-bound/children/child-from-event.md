```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChEvtConfigurationAdded struct {
    DashboardID     string `json:"dashboardId"`
    ConfigurationID string `json:"configurationId"`
    Name            string `json:"name"`
}

type MbChEvtConfigurationRenamed struct {
    DashboardID string `json:"dashboardId"`
    ID          string `json:"id"`
    Name        string `json:"name"`
}

type MbChEvtConfiguration struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

type MbChEvtDashboard struct {
    ID             string                 `json:"id" chronicle:"key"`
    Name           string                 `json:"name"`
    Configurations []MbChEvtConfiguration `json:"configurations" chronicle:"children(MbChEvtConfigurationAdded,key=configurationId,identified-by=id,parent-key=dashboardId)"`
}

func registerMbChEvtDashboard(registry *chronicle.Registry) (readmodels.Model[MbChEvtDashboard], error) {
    _, err := chronicle.RegisterEvent[MbChEvtConfigurationAdded](registry, events.WithID("mb-ch-evt-configuration-added"))
    if err != nil {
        return readmodels.Model[MbChEvtDashboard]{}, err
    }
    configurationRenamed, err := chronicle.RegisterEvent[MbChEvtConfigurationRenamed](registry, events.WithID("mb-ch-evt-configuration-renamed"))
    if err != nil {
        return readmodels.Model[MbChEvtDashboard]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChEvtDashboard](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.WithNodes(projections.Node[MbChEvtConfiguration](
            projections.FromEvent(configurationRenamed,
                projections.UsingKey(projections.Path[MbChEvtConfigurationRenamed, string]("id")),
                projections.UsingParentKey(projections.Path[MbChEvtConfigurationRenamed, string]("dashboardId")))))))
}
```

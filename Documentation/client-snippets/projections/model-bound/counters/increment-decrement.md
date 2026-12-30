```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCnt4UserConnected struct{}

type MbCnt4UserDisconnected struct{}

type MbCnt4ServerStatistics struct {
    ServerID          string `json:"serverId" chronicle:"key"`
    ActiveConnections int32  `json:"activeConnections" chronicle:"increment(MbCnt4UserConnected);decrement(MbCnt4UserDisconnected)"`
}

func registerMbCnt4ServerStatistics(registry *chronicle.Registry) (readmodels.Model[MbCnt4ServerStatistics], error) {
    _, err := chronicle.RegisterEvent[MbCnt4UserConnected](registry, events.WithID("mb-cnt4-user-connected"))
    if err != nil {
        return readmodels.Model[MbCnt4ServerStatistics]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCnt4UserDisconnected](registry, events.WithID("mb-cnt4-user-disconnected"))
    if err != nil {
        return readmodels.Model[MbCnt4ServerStatistics]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCnt4ServerStatistics](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

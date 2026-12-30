```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCnt1UserLoggedIn struct{}

type MbCnt1UserStatistics struct {
    UserID     string `json:"userId" chronicle:"key"`
    LoginCount int32  `json:"loginCount" chronicle:"increment(MbCnt1UserLoggedIn)"`
}

func registerMbCnt1UserStatistics(registry *chronicle.Registry) (readmodels.Model[MbCnt1UserStatistics], error) {
    _, err := chronicle.RegisterEvent[MbCnt1UserLoggedIn](registry, events.WithID("mb-cnt1-user-logged-in"))
    if err != nil {
        return readmodels.Model[MbCnt1UserStatistics]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCnt1UserStatistics](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

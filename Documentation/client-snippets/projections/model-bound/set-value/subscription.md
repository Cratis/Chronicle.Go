```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbSv3SubscriptionStarted struct{}

type MbSv3SubscriptionPaused struct{}

type MbSv3SubscriptionCanceled struct{}

type MbSv3Subscription struct {
    ID    string `json:"id" chronicle:"key"`
    State string `json:"state" chronicle:"value(MbSv3SubscriptionStarted,value=\"active\");value(MbSv3SubscriptionPaused,value=\"paused\");value(MbSv3SubscriptionCanceled,value=\"canceled\")"`
}

func registerMbSv3Subscription(registry *chronicle.Registry) (readmodels.Model[MbSv3Subscription], error) {
    _, err := chronicle.RegisterEvent[MbSv3SubscriptionStarted](registry, events.WithID("mb-sv3-subscription-started"))
    if err != nil {
        return readmodels.Model[MbSv3Subscription]{}, err
    }
    _, err = chronicle.RegisterEvent[MbSv3SubscriptionPaused](registry, events.WithID("mb-sv3-subscription-paused"))
    if err != nil {
        return readmodels.Model[MbSv3Subscription]{}, err
    }
    _, err = chronicle.RegisterEvent[MbSv3SubscriptionCanceled](registry, events.WithID("mb-sv3-subscription-canceled"))
    if err != nil {
        return readmodels.Model[MbSv3Subscription]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbSv3Subscription](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbChRemJoinFeatureActivated struct {
    FeatureID string `json:"featureId"`
    Name      string `json:"name"`
}

type MbChRemJoinFeatureDeactivated struct {
    FeatureID string `json:"featureId"`
}

type MbChRemJoinFeature struct {
    FeatureID string `json:"featureId" chronicle:"key"`
    Name      string `json:"name"`
}

type MbChRemJoinSubscription struct {
    SubscriptionID string               `json:"subscriptionId" chronicle:"key"`
    Features       []MbChRemJoinFeature `json:"features" chronicle:"children(MbChRemJoinFeatureActivated,key=featureId,identified-by=featureId);remove-join(MbChRemJoinFeatureDeactivated,key=featureId)"`
}

func registerMbChRemJoinSubscription(registry *chronicle.Registry) (readmodels.Model[MbChRemJoinSubscription], error) {
    _, err := chronicle.RegisterEvent[MbChRemJoinFeatureActivated](registry, events.WithID("mb-ch-rem-join-feature-activated"))
    if err != nil {
        return readmodels.Model[MbChRemJoinSubscription]{}, err
    }
    _, err = chronicle.RegisterEvent[MbChRemJoinFeatureDeactivated](registry, events.WithID("mb-ch-rem-join-feature-deactivated"))
    if err != nil {
        return readmodels.Model[MbChRemJoinSubscription]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbChRemJoinSubscription](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

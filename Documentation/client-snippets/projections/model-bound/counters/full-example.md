```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCnt5UserLoggedInFull struct {
    Timestamp time.Time `json:"timestamp"`
}

type MbCnt5UserLoggedOutFull struct {
    Timestamp time.Time `json:"timestamp"`
}

type MbCnt5PurchaseMade struct {
    Amount float64 `json:"amount"`
}

type MbCnt5RefundIssued struct {
    Amount float64 `json:"amount"`
}

type MbCnt5UserActivity struct {
    UserID         string  `json:"userId" chronicle:"key"`
    TotalLogins    int32   `json:"totalLogins" chronicle:"count(MbCnt5UserLoggedInFull)"`
    TotalLogouts   int32   `json:"totalLogouts" chronicle:"count(MbCnt5UserLoggedOutFull)"`
    ActiveSessions int32   `json:"activeSessions" chronicle:"increment(MbCnt5UserLoggedInFull);decrement(MbCnt5UserLoggedOutFull)"`
    PurchaseCount  int32   `json:"purchaseCount" chronicle:"count(MbCnt5PurchaseMade)"`
    RefundCount    int32   `json:"refundCount" chronicle:"count(MbCnt5RefundIssued)"`
    NetSpent       float64 `json:"netSpent" chronicle:"add(MbCnt5PurchaseMade,from=amount);subtract(MbCnt5RefundIssued,from=amount)"`
}

func registerMbCnt5UserActivity(registry *chronicle.Registry) (readmodels.Model[MbCnt5UserActivity], error) {
    _, err := chronicle.RegisterEvent[MbCnt5UserLoggedInFull](registry, events.WithID("mb-cnt5-user-logged-in-full"))
    if err != nil {
        return readmodels.Model[MbCnt5UserActivity]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCnt5UserLoggedOutFull](registry, events.WithID("mb-cnt5-user-logged-out-full"))
    if err != nil {
        return readmodels.Model[MbCnt5UserActivity]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCnt5PurchaseMade](registry, events.WithID("mb-cnt5-purchase-made"))
    if err != nil {
        return readmodels.Model[MbCnt5UserActivity]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCnt5RefundIssued](registry, events.WithID("mb-cnt5-refund-issued"))
    if err != nil {
        return readmodels.Model[MbCnt5UserActivity]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCnt5UserActivity](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

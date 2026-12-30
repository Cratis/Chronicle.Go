```go
import (
    "time"
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
    "slices"
)

type Ep2Activity struct {
    Type        string    `json:"type"`
    Timestamp   time.Time `json:"timestamp"`
    Description string    `json:"description"`
}

type Ep2CustomerAction struct {
    Type        string `json:"type"`
    Description string `json:"description"`
}

type Ep2CustomerActivityLog struct {
    ID         string        `json:"id" chronicle:"key"`
    Activities []Ep2Activity `json:"activities"`
}

func registerEp2CustomerActivityLogReducer(registry *chronicle.Registry) (readmodels.Model[Ep2CustomerActivityLog], error) {
    if _, err := chronicle.RegisterEvent[Ep2CustomerAction](registry, events.WithID("ep2-customer-action")); err != nil {
        return readmodels.Model[Ep2CustomerActivityLog]{}, err
    }
    m, err := chronicle.RegisterReadModel[Ep2CustomerActivityLog](registry)
    if err != nil {
        return m, err
    }
    err = chronicle.RegisterReducerHandlers(registry, m, "ep2-customer-activity-log", []reducers.Handler{
        reducers.On(func(_ context.Context, event Ep2CustomerAction, cur *Ep2CustomerActivityLog, ec events.Context) (*Ep2CustomerActivityLog, error) {
            next := Ep2CustomerActivityLog{ID: string(ec.SourceID)}
            if cur != nil {
                // Copy rather than mutate: the previous slice may still be referenced by a held snapshot.
                next.Activities = slices.Clone(cur.Activities)
            }
            next.Activities = append(next.Activities, Ep2Activity{Type: event.Type, Timestamp: ec.Occurred, Description: event.Description})
            return &next, nil
        }),
    })
    return m, err
}
```

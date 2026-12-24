```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbSv4ThingHappened struct{}

type MbSv4Thing struct {
    ID          string  `json:"id" chronicle:"key"`
    StatusLabel string  `json:"statusLabel" chronicle:"value(MbSv4ThingHappened,value=\"pending\")"`
    Priority    int32   `json:"priority" chronicle:"value(MbSv4ThingHappened,value=42)"`
    IsActive    bool    `json:"isActive" chronicle:"value(MbSv4ThingHappened,value=true)"`
    Score       float64 `json:"score" chronicle:"value(MbSv4ThingHappened,value=3.14)"`
}

func registerMbSv4Thing(registry *chronicle.Registry) (readmodels.Model[MbSv4Thing], error) {
    _, err := chronicle.RegisterEvent[MbSv4ThingHappened](registry, events.WithID("mb-sv4-thing-happened"))
    if err != nil {
        return readmodels.Model[MbSv4Thing]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbSv4Thing](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

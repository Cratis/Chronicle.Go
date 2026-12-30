```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbSv2OrderPlaced struct {
    CustomerName string `json:"customerName"`
}

type MbSv2OrderCanceled struct{}

type MbSv2Order struct {
    ID           string `json:"id" chronicle:"key"`
    CustomerName string `json:"customerName" chronicle:"set(MbSv2OrderPlaced,from=customerName)"`
    Status       string `json:"status" chronicle:"value(MbSv2OrderPlaced,value=\"active\");value(MbSv2OrderCanceled,value=\"canceled\")"`
}

func registerMbSv2Order(registry *chronicle.Registry) (readmodels.Model[MbSv2Order], error) {
    _, err := chronicle.RegisterEvent[MbSv2OrderPlaced](registry, events.WithID("mb-sv2-order-placed"))
    if err != nil {
        return readmodels.Model[MbSv2Order]{}, err
    }
    _, err = chronicle.RegisterEvent[MbSv2OrderCanceled](registry, events.WithID("mb-sv2-order-canceled"))
    if err != nil {
        return readmodels.Model[MbSv2Order]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbSv2Order](registry)
    if err != nil {
        return model, err
    }
    return model, nil
}
```

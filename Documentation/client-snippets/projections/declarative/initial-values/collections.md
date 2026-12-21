```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type InitialValuesAddress struct {
    Street string `json:"street"`
    City   string `json:"city"`
}

type InitialValuesCustomerRegistered struct {
    Name string `json:"name"`
}

type InitialValuesCustomerRecord struct {
    ID        string                  `json:"id" chronicle:"key"`
    Name      string                  `json:"name"`
    Addresses []InitialValuesAddress  `json:"addresses"`
    Tags      []string                `json:"tags"`
}

func initialValuesCustomerRecord(model readmodels.Model[InitialValuesCustomerRecord], registered events.Type[InitialValuesCustomerRegistered]) (projections.Declaration, error) {
    builder := projections.NewBuilder("initial-values-collections", model,
        projections.WithInitialValues(InitialValuesCustomerRecord{Addresses: []InitialValuesAddress{}, Tags: []string{}}))
    projections.From(builder, registered, nil)
    return builder.Build()
}
```

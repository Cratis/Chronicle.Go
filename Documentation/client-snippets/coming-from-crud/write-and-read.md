```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type CrudComparisonAddressChanged struct {
    Address string `json:"address"`
}

type CrudComparisonCustomerCard struct {
    ID      string `json:"id" chronicle:"key"`
    Name    string `json:"name"`
    Address string `json:"address"`
}

func changeAddress(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[CrudComparisonCustomerCard], customerID events.SourceID, newAddress string) (readmodels.Instance[CrudComparisonCustomerCard], error) {
    if _, err := store.EventLog().Append(ctx, customerID, CrudComparisonAddressChanged{Address: newAddress}); err != nil {
        return readmodels.Instance[CrudComparisonCustomerCard]{}, err
    }
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(customerID))
}
```

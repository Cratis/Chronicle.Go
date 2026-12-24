```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type DesigningReadModelsCustomerRenamed struct {
    Name string `json:"name"`
}

type DesigningReadModelsCustomerDetail struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

type DesigningReadModelsCustomerDetailReducer struct{}

func (DesigningReadModelsCustomerDetailReducer) Renamed(event DesigningReadModelsCustomerRenamed, _ *DesigningReadModelsCustomerDetail, ec events.Context) *DesigningReadModelsCustomerDetail {
    return &DesigningReadModelsCustomerDetail{ID: string(ec.SourceID), Name: event.Name}
}

// Passive: no observer materializes this, so Chronicle computes it from the events on every read.
func registerCustomerDetail(registry *chronicle.Registry) (readmodels.Model[DesigningReadModelsCustomerDetail], error) {
    if _, err := chronicle.RegisterEvent[DesigningReadModelsCustomerRenamed](registry, events.WithID("designing-read-models-customer-renamed")); err != nil {
        return readmodels.Model[DesigningReadModelsCustomerDetail]{}, err
    }
    model, err := chronicle.RegisterReadModel[DesigningReadModelsCustomerDetail](registry, readmodels.Passive())
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[DesigningReadModelsCustomerDetailReducer](registry, model, func() DesigningReadModelsCustomerDetailReducer { return DesigningReadModelsCustomerDetailReducer{} })
}

func getDetail(ctx context.Context, store *chronicle.EventStore, model readmodels.Model[DesigningReadModelsCustomerDetail], customerID events.SourceID) (readmodels.Instance[DesigningReadModelsCustomerDetail], error) {
    return readmodels.For(store.ReadModels(), model).Get(ctx, readmodels.Key(customerID))
}
```

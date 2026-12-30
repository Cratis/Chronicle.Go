```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
    "github.com/cratis/chronicle.go/reducers"
)

type RedactionReducerPersonRegistered struct {
    Name string `json:"name"`
}

type RedactionPersonReadModel struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

func registerRedactionReducer(registry *chronicle.Registry) (readmodels.Model[RedactionPersonReadModel], error) {
    if _, err := chronicle.RegisterEvent[RedactionReducerPersonRegistered](registry, events.WithID("redaction-reducer-person-registered")); err != nil {
        return readmodels.Model[RedactionPersonReadModel]{}, err
    }
    if _, err := chronicle.RegisterEvent[events.EventRedacted](registry, events.WithID(events.RedactedTypeID)); err != nil {
        return readmodels.Model[RedactionPersonReadModel]{}, err
    }
    model, err := chronicle.RegisterReadModel[RedactionPersonReadModel](registry)
    if err != nil {
        return model, err
    }
    err = chronicle.RegisterReducerHandlers(registry, model, "redaction-person-read-model", []reducers.Handler{
        reducers.On(func(_ context.Context, event RedactionReducerPersonRegistered, _ *RedactionPersonReadModel, ec events.Context) (*RedactionPersonReadModel, error) {
            return &RedactionPersonReadModel{ID: string(ec.SourceID), Name: event.Name}, nil
        }),
        // Return nil to remove the read model, or a blanked-out model to keep it.
        reducers.On(func(_ context.Context, _ events.EventRedacted, current *RedactionPersonReadModel, _ events.Context) (*RedactionPersonReadModel, error) {
            return nil, nil
        }),
    })
    return model, err
}
```

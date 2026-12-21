```go
import (
    "context"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/reducers"
    "github.com/cratis/chronicle.go/observation"
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

type RbTSeatsAdded struct {
    Seats int32 `json:"seats"`
}

type RbTSeatsRemoved struct {
    Seats int32 `json:"seats"`
}

type RbTVenue struct {
    ID    string `json:"id" chronicle:"key"`
    Seats int32  `json:"seats"`
}

type RbTVenueFolds struct{}

func (RbTVenueFolds) Reduce(batch *observation.EventBatch, current *RbTVenue) *RbTVenue {
    next := RbTVenue{}
    if current != nil {
        next = *current
    }
    for _, item := range batch.All() {
        switch event := item.Event.(type) {
        case RbTSeatsAdded:
            next.Seats += event.Seats
        case RbTSeatsRemoved:
            next.Seats -= event.Seats
        }
    }
    return &next
}

func TestWhenSeatsAreAddedAndRemoved(t *testing.T) {
    registry := chronicle.NewRegistry()
    if _, err := chronicle.RegisterEvent[RbTSeatsAdded](registry, events.WithID("rbt-seats-added")); err != nil {
        t.Fatal(err)
    }
    if _, err := chronicle.RegisterEvent[RbTSeatsRemoved](registry, events.WithID("rbt-seats-removed")); err != nil {
        t.Fatal(err)
    }
    model, err := chronicle.RegisterReadModel[RbTVenue](registry)
    if err != nil {
        t.Fatal(err)
    }
    if err := chronicle.RegisterReducer[RbTVenueFolds](registry, model, func() RbTVenueFolds { return RbTVenueFolds{} },
        reducers.WithBatchMethod("Reduce", observation.Observes[RbTSeatsAdded](), observation.Observes[RbTSeatsRemoved]())); err != nil {
        t.Fatal(err)
    }
    scenario := chronicletest.NewReadModelScenario[RbTVenue](t, chronicletest.Config{Registry: registry})
    ctx := context.Background()

    if err := scenario.Given(ctx, "venue-1", RbTSeatsAdded{Seats: 100}, RbTSeatsRemoved{Seats: 20}); err != nil {
        t.Fatal(err)
    }
    instance, err := scenario.Instance(ctx)
    if err != nil {
        t.Fatal(err)
    }
    t.Run("should fold the events in one call", func(t *testing.T) {
        if instance.Value.Seats != 80 {
            t.Fatalf("seats = %d, want 80", instance.Value.Seats)
        }
    })
}
```

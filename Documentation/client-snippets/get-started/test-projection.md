```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type TestProjectionEvent struct {
    Message string `json:"message"`
}

type TestProjection struct {
    ID          string `json:"id" chronicle:"key"`
    Message     string `json:"message" chronicle:"set(TestProjectionEvent)"`
    EventSource string `json:"eventSource" chronicle:"context(TestProjectionEvent,from=eventSourceId)"`
}

// The projection builds queryable state.
func registerTestProjection(registry *chronicle.Registry) (readmodels.Model[TestProjection], error) {
    if _, err := chronicle.RegisterEvent[TestProjectionEvent](registry, events.WithID("test-projection-event")); err != nil {
        return readmodels.Model[TestProjection]{}, err
    }
    return chronicle.RegisterReadModel[TestProjection](registry)
}
```

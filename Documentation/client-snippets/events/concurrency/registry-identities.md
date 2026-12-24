```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/eventsequences"
)

type ExplicitOrderPlaced struct {
    Total float64 `json:"total"`
}

func scopeForOrder(source events.SourceID, orderPlaced events.Type[ExplicitOrderPlaced]) eventsequences.Scope {
    // The registered event type's reference carries its identity, so the scope matches exactly that type.
    return eventsequences.Scope{
        Expectation: eventsequences.Resolve(),
        Filter: eventsequences.ScopeFilter{
            SourceID:   &source,
            EventTypes: []events.TypeRef{orderPlaced.Ref()},
        },
    }
}
```

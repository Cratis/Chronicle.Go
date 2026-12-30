```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/graphs"
)

type GrSkPersonRegistered struct {
    PersonID string `json:"personId"`
}

type GrSkPerson struct {
    ID string `json:"id" chronicle:"key"`
}

func grSkOptions() []chronicle.ClientOption {
    // Neo4j is the default. The in-memory graph sink keeps the graph in the kernel's memory.
    return []chronicle.ClientOption{chronicle.WithDefaultGraphSinkType(graphs.InMemoryGraph)}
}

// A single graph can choose its own sink instead of the client default.
func grSkInMemoryGraph(registered events.Type[GrSkPersonRegistered]) (graphs.Declaration, error) {
    person := graphs.NewNode[GrSkPerson]().From(registered, graphs.UsingKey("personId"))
    return graphs.New("People", person).UsingSink(graphs.InMemoryGraph).Build()
}
```

```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/graphs"
)

type GrIdPlaceVisited struct {
    PersonID string `json:"personId"`
    PlaceID  string `json:"placeId"`
    VisitID  string `json:"visitId"`
}

type GrIdPerson struct {
    ID string `json:"id" chronicle:"key"`
}

type GrIdPlace struct {
    ID string `json:"id" chronicle:"key"`
}

// Visited is an edge with its own identity, so the same person can visit the same place many times.
type GrIdVisited struct {
    VisitID string `json:"visitId"`
    Times   int32  `json:"times"`
}

func grIdGraph(visited events.Type[GrIdPlaceVisited]) (graphs.Declaration, error) {
    person := graphs.NewNode[GrIdPerson]().From(visited, graphs.UsingKey("personId"))
    place := graphs.NewNode[GrIdPlace]().From(visited, graphs.UsingKey("placeId"))
    visit := graphs.NewEdge[GrIdVisited](person, place).
        Named("VISITED").
        IdentifiedBy("visitId").
        From(visited,
            graphs.UsingSourceKey("personId"),
            graphs.UsingTargetKey("placeId"),
            graphs.UsingIdentity("visitId"),
            graphs.Count("times"))
    return graphs.New("Visits", person, place, visit).Build()
}
```

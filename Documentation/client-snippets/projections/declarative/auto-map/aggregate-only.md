```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclAggArrangementSet struct {
    Location string `json:"location"`
}

type DeclAggCandidateSubmitted struct {
    Name     string `json:"name"`
    Location string `json:"location"`
}

type DeclAggAssignmentSummary struct {
    ID             string `json:"id" chronicle:"key"`
    Location       string `json:"location"`
    CandidateCount int32  `json:"candidateCount"`
}

func declAggAssignmentSummary(
    model readmodels.Model[DeclAggAssignmentSummary],
    arrangementSet events.Type[DeclAggArrangementSet],
    candidateSubmitted events.Type[DeclAggCandidateSubmitted],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("auto-map-aggregate-only", model)
    projections.From(builder, arrangementSet, nil)
    // Count aggregates only; the event's Name and Location are not mapped.
    projections.From(builder, candidateSubmitted, func(from *projections.FromBuilder[DeclAggAssignmentSummary, DeclAggCandidateSubmitted]) {
        projections.Count(from, projections.Path[DeclAggAssignmentSummary, int32]("candidateCount"))
    })
    return builder.Build()
}
```

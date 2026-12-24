```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvAggArrangementSet struct {
    Location string `json:"location"`
}

type MbCvAggCandidateSubmitted struct {
    Name     string `json:"name"`
    Location string `json:"location"`
}

type MbCvAggAssignmentSummary struct {
    ID             string `json:"id" chronicle:"key"`
    Location       string `json:"location" chronicle:"set(MbCvAggArrangementSet,from=location)"`
    CandidateCount int32  `json:"candidateCount" chronicle:"count(MbCvAggCandidateSubmitted)"`
}

func registerMbCvAggAssignmentSummary(registry *chronicle.Registry) (readmodels.Model[MbCvAggAssignmentSummary], error) {
    arrangementSet, err := chronicle.RegisterEvent[MbCvAggArrangementSet](registry, events.WithID("mb-cv-agg-arrangement-set"))
    if err != nil {
        return readmodels.Model[MbCvAggAssignmentSummary]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCvAggCandidateSubmitted](registry, events.WithID("mb-cv-agg-candidate-submitted"))
    if err != nil {
        return readmodels.Model[MbCvAggAssignmentSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvAggAssignmentSummary](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(arrangementSet)))
}
```

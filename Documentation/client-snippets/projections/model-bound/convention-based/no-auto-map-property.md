```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbCvNoAutoPropWorkArrangementSet struct {
    Location string `json:"location"`
    WorkMode int32  `json:"workMode"`
}

type MbCvNoAutoPropCandidateSubmitted struct {
    Name     string `json:"name"`
    Location string `json:"location"`
}

type MbCvNoAutoPropAssignmentSummary struct {
    ID            string `json:"id" chronicle:"key"`
    Location      string `json:"location" chronicle:"no-auto;set(MbCvNoAutoPropWorkArrangementSet,from=location)"`
    CandidateName string `json:"candidateName" chronicle:"set(MbCvNoAutoPropCandidateSubmitted,from=name)"`
}

func registerMbCvNoAutoPropAssignmentSummary(registry *chronicle.Registry) (readmodels.Model[MbCvNoAutoPropAssignmentSummary], error) {
    workArrangementSet, err := chronicle.RegisterEvent[MbCvNoAutoPropWorkArrangementSet](registry, events.WithID("mb-cv-no-auto-prop-work-arrangement-set"))
    if err != nil {
        return readmodels.Model[MbCvNoAutoPropAssignmentSummary]{}, err
    }
    _, err = chronicle.RegisterEvent[MbCvNoAutoPropCandidateSubmitted](registry, events.WithID("mb-cv-no-auto-prop-candidate-submitted"))
    if err != nil {
        return readmodels.Model[MbCvNoAutoPropAssignmentSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[MbCvNoAutoPropAssignmentSummary](registry)
    if err != nil {
        return model, err
    }
    return model, registry.AddProjection(projections.ModelBound(model,
        projections.FromEvent(workArrangementSet)))
}
```

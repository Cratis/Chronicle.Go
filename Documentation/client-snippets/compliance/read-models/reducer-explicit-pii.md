```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type ComplianceReadModelsPatientAdmitted struct {
    Name       string    `json:"name"`
    AdmittedAt time.Time `json:"admittedAt"`
}

type ComplianceReadModelsPatientSummary struct {
    ID             string    `json:"id" chronicle:"key"`
    Name           string    `json:"name" chronicle:"pii"`
    LastAdmittedAt time.Time `json:"lastAdmittedAt"`
}

type ComplianceReadModelsPatientSummaryReducer struct{}

func (ComplianceReadModelsPatientSummaryReducer) Admitted(event ComplianceReadModelsPatientAdmitted, _ *ComplianceReadModelsPatientSummary, ec events.Context) *ComplianceReadModelsPatientSummary {
    return &ComplianceReadModelsPatientSummary{ID: string(ec.SourceID), Name: event.Name, LastAdmittedAt: event.AdmittedAt}
}

func registerPatientSummary(registry *chronicle.Registry) (readmodels.Model[ComplianceReadModelsPatientSummary], error) {
    if _, err := chronicle.RegisterEvent[ComplianceReadModelsPatientAdmitted](registry, events.WithID("compliance-read-models-patient-admitted")); err != nil {
        return readmodels.Model[ComplianceReadModelsPatientSummary]{}, err
    }
    model, err := chronicle.RegisterReadModel[ComplianceReadModelsPatientSummary](registry)
    if err != nil {
        return model, err
    }
    return model, chronicle.RegisterReducer[ComplianceReadModelsPatientSummaryReducer](registry, model, func() ComplianceReadModelsPatientSummaryReducer { return ComplianceReadModelsPatientSummaryReducer{} })
}
```

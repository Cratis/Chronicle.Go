```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/readmodels"
)

type ComplianceReadModelsEmployeeRegistered struct {
    Name       string `json:"name"`
    Department string `json:"department"`
}

type ComplianceReadModelsEmployee struct {
    ID         string `json:"id" chronicle:"key"`
    Name       string `json:"name" chronicle:"pii;set(ComplianceReadModelsEmployeeRegistered)"`
    Department string `json:"department" chronicle:"set(ComplianceReadModelsEmployeeRegistered)"`
}

func registerComplianceReadModelsEmployee(registry *chronicle.Registry) (readmodels.Model[ComplianceReadModelsEmployee], error) {
    if _, err := chronicle.RegisterEvent[ComplianceReadModelsEmployeeRegistered](registry, events.WithID("compliance-read-models-employee-registered")); err != nil {
        return readmodels.Model[ComplianceReadModelsEmployee]{}, err
    }
    // The read model carries the same classification as the events it is projected from.
    return chronicle.RegisterReadModel[ComplianceReadModelsEmployee](registry)
}
```

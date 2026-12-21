```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type NestedContractContract struct {
    ContractID string    `json:"contractID"`
    StartDate  time.Time `json:"startDate"`
    EndDate    time.Time `json:"endDate"`
    Type       string    `json:"type"`
}

type NestedContractEmployeeHired struct {
    Name       string `json:"name"`
    Department string `json:"department"`
}

type NestedContractContractStarted struct {
    ContractID string    `json:"contractID"`
    StartDate  time.Time `json:"startDate"`
    EndDate    time.Time `json:"endDate"`
    Type       string    `json:"type"`
}

type NestedContractContractExtended struct {
    NewEndDate time.Time `json:"newEndDate"`
}

type NestedContractContractEnded struct{}

type NestedContractEmployee struct {
    ID             string                  `json:"id" chronicle:"key"`
    Name           string                  `json:"name"`
    Department     string                  `json:"department"`
    ActiveContract *NestedContractContract `json:"activeContract"`
}

func nestedContractEmployee(
    model readmodels.Model[NestedContractEmployee],
    employeeHired events.Type[NestedContractEmployeeHired],
    contractStarted events.Type[NestedContractContractStarted],
    contractExtended events.Type[NestedContractContractExtended],
    contractEnded events.Type[NestedContractContractEnded],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("nested-employee-contract", model)
    projections.From(builder, employeeHired, nil)
    projections.Nested(builder, projections.Path[NestedContractEmployee, *NestedContractContract]("activeContract"), func(contract *projections.Builder[NestedContractContract]) {
        projections.From(contract, contractStarted, nil)
        projections.From(contract, contractExtended, func(from *projections.FromBuilder[NestedContractContract, NestedContractContractExtended]) {
        projections.Map(from, projections.Path[NestedContractContract, time.Time]("endDate"), projections.Path[NestedContractContractExtended, time.Time]("newEndDate"))
    })
    }, projections.ClearWith(contractEnded))
    return builder.Build()
}
```

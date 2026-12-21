```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
)

type NestedContractEventsEmployeeHired struct {
    Name       string `json:"name"`
    Department string `json:"department"`
}

type NestedContractEventsContractStarted struct {
    ContractID string    `json:"contractId"`
    StartDate  time.Time `json:"startDate"`
    EndDate    time.Time `json:"endDate"`
    Type       string    `json:"type"`
}

type NestedContractEventsContractExtended struct {
    NewEndDate time.Time `json:"newEndDate"`
}

type NestedContractEventsContractEnded struct{}

func registerNestedContractEventsEvents(registry *chronicle.Registry) error {
    if _, err := chronicle.RegisterEvent[NestedContractEventsEmployeeHired](registry, events.WithID("nested-contract-events-employee-hired")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[NestedContractEventsContractStarted](registry, events.WithID("nested-contract-events-contract-started")); err != nil {
        return err
    }
    if _, err := chronicle.RegisterEvent[NestedContractEventsContractExtended](registry, events.WithID("nested-contract-events-contract-extended")); err != nil {
        return err
    }
    _, err := chronicle.RegisterEvent[NestedContractEventsContractEnded](registry, events.WithID("nested-contract-events-contract-ended"))
    return err
}
```

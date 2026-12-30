```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnE5LoanCheckedOut struct {
    Title string `json:"title"`
}

type CnE5LoanReturned struct{}

type CnE5LoanWrittenOff struct{}

func registerCnE5(registry *chronicle.Registry) error {
    loanCheckedOut, err := chronicle.RegisterEvent[CnE5LoanCheckedOut](registry, events.WithID("cn-e5-loan-checked-out"))
    if err != nil {
        return err
    }
    loanReturned, err := chronicle.RegisterEvent[CnE5LoanReturned](registry, events.WithID("cn-e5-loan-returned"))
    if err != nil {
        return err
    }
    loanWrittenOff, err := chronicle.RegisterEvent[CnE5LoanWrittenOff](registry, events.WithID("cn-e5-loan-written-off"))
    if err != nil {
        return err
    }
    definition, err := // A loan is open until it is returned or written off.
    constraints.UniqueEventTypes(loanCheckedOut.Descriptor()).
        WithName("OneOpenLoan").
        RemovedWith(loanReturned.Descriptor(), loanWrittenOff.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

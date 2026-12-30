```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/constraints"
)

type CnE6LoanCheckedOut struct {
    Title string `json:"title"`
}

type CnE6LoanReturned struct{}

func registerCnE6(registry *chronicle.Registry) error {
    loanCheckedOut, err := chronicle.RegisterEvent[CnE6LoanCheckedOut](registry, events.WithID("cn-e6-loan-checked-out"))
    if err != nil {
        return err
    }
    loanReturned, err := chronicle.RegisterEvent[CnE6LoanReturned](registry, events.WithID("cn-e6-loan-returned"))
    if err != nil {
        return err
    }
    definition, err := // One open loan per borrower per branch: the stream decides which cycle an event belongs to.
    constraints.UniqueEventTypes(loanCheckedOut.Descriptor()).
        WithName("OneOpenLoanPerBranch").
        PerEventStreamID().
        RemovedWith(loanReturned.Descriptor()).
        Build()
    if err != nil {
        return err
    }
    return registry.AddConstraint(definition)
}
```

```go
import (
    "github.com/cratis/chronicle.go/chronicletest"
    "testing"
)

func requireRealProjections(t *testing.T, scenario *chronicletest.ReadModelScenario[OrderSummary]) {
    // Fail the test before any assertion that would run against a substituted layer.
    chronicletest.RequireFidelity(t, scenario.Fidelity(), chronicletest.ProjectionExecution)
}

type OrderSummary struct {
    ID string `json:"id" chronicle:"key"`
}
```

```go
import (
    "github.com/cratis/chronicle.go/eventsequences"
    "testing"
)

type TestingScenarioAuthorRegistered struct {
    Name string `json:"name"`
}

type TestingScenarioBookAdded struct {
    Title string `json:"title"`
}

func assertNoConstraintViolations(t *testing.T, result eventsequences.AppendResult) {
    t.Helper()
    if len(result.ConstraintViolations) != 0 {
        t.Fatalf("unexpected constraint violations: %v", result.ConstraintViolations)
    }
}
```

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

func assertHasConcurrencyViolations(t *testing.T, result eventsequences.AppendResult) {
    t.Helper()
    if len(result.ConcurrencyViolations) == 0 {
        t.Fatal("expected concurrency violations")
    }
}

func assertNoConcurrencyViolations(t *testing.T, result eventsequences.AppendResult) {
    t.Helper()
    if len(result.ConcurrencyViolations) != 0 {
        t.Fatalf("unexpected concurrency violations: %v", result.ConcurrencyViolations)
    }
}
```

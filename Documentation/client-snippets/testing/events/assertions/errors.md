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

func assertHasErrors(t *testing.T, result eventsequences.AppendResult) {
    t.Helper()
    if len(result.Errors) == 0 {
        t.Fatal("expected append errors")
    }
}

func assertNoErrors(t *testing.T, result eventsequences.AppendResult) {
    t.Helper()
    if len(result.Errors) != 0 {
        t.Fatalf("unexpected append errors: %v", result.Errors)
    }
}
```

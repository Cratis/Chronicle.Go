```go
import (
    "github.com/cratis/chronicle.go/chronicletest"
    "fmt"
)

func printSubstitutions(scenario *chronicletest.ReadModelScenario[OrderSummary]) {
    for _, layer := range scenario.Fidelity().Substitutions() {
        fmt.Println("Substituted layer:", layer)
    }
}

type OrderSummary struct {
    ID string `json:"id" chronicle:"key"`
}
```

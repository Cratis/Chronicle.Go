```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type RmrCollAccount struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

type RmrCollAccountBatchProjector struct{}

// A collection parameter receives every model that changed together.
func (*RmrCollAccountBatchProjector) Modified(accounts []RmrCollAccount) {
    for _, account := range accounts {
        syncAccount(account)
    }
}

func syncAccount(account RmrCollAccount) {}

func registerRmrCollBatchProjector(registry *chronicle.Registry, model readmodels.Model[RmrCollAccount]) error {
    return chronicle.RegisterReadModelReactor[*RmrCollAccountBatchProjector](registry, model, func() *RmrCollAccountBatchProjector { return &RmrCollAccountBatchProjector{} })
}
```

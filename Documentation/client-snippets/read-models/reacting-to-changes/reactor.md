```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type RmrAccount struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

type RmrAccountNotifier struct{}

func (*RmrAccountNotifier) Added(account RmrAccount)    { sendWelcome(account) }
func (*RmrAccountNotifier) Modified(account RmrAccount) { sendUpdated(account) }
func (*RmrAccountNotifier) Removed(account *RmrAccount) { sendClosed(account) }

func sendWelcome(account RmrAccount)   {}
func sendUpdated(account RmrAccount)   {}
func sendClosed(account *RmrAccount)   {}

func registerRmrAccountNotifier(registry *chronicle.Registry, model readmodels.Model[RmrAccount]) error {
    return chronicle.RegisterReadModelReactor[*RmrAccountNotifier](registry, model, func() *RmrAccountNotifier { return &RmrAccountNotifier{} })
}
```

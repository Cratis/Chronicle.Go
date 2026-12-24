```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecPassiveUserSummary struct {
    ID          string    `json:"id" chronicle:"key"`
    Name        string    `json:"name"`
    Email       string    `json:"email"`
    LoginCount  int32     `json:"loginCount"`
    LastLoginAt time.Time `json:"lastLoginAt"`
}

func registerDecPassiveUserSummary(registry *chronicle.Registry) (readmodels.Model[DecPassiveUserSummary], error) {
    return chronicle.RegisterReadModel[DecPassiveUserSummary](registry)
}
```

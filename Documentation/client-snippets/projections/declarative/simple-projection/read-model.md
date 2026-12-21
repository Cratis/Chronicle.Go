```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecSimpleUser struct {
    ID        string    `json:"id" chronicle:"key"`
    Name      string    `json:"name"`
    Email     string    `json:"email"`
    CreatedAt time.Time `json:"createdAt"`
}

func registerDecSimpleUser(registry *chronicle.Registry) (readmodels.Model[DecSimpleUser], error) {
    return chronicle.RegisterReadModel[DecSimpleUser](registry)
}
```

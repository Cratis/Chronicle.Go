```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type DecJoinsUser struct {
    ID               string  `json:"id" chronicle:"key"`
    Name             string  `json:"name"`
    Email            string  `json:"email"`
    GroupID          *string `json:"groupId"`
    GroupName        *string `json:"groupName"`
    GroupDescription *string `json:"groupDescription"`
}

func registerDecJoinsUser(registry *chronicle.Registry) (readmodels.Model[DecJoinsUser], error) {
    return chronicle.RegisterReadModel[DecJoinsUser](registry)
}
```

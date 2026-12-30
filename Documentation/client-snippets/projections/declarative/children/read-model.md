```go
import (
    chronicle "github.com/cratis/chronicle.go"
    "github.com/cratis/chronicle.go/readmodels"
)

type GroupMember struct {
    UserID string `json:"userId"`
    Role   string `json:"role"`
}

type GroupWithMembers struct {
    ID          string        `json:"id" chronicle:"key"`
    Name        string        `json:"name"`
    Description string        `json:"description"`
    Members     []GroupMember `json:"members"`
}

func registerGroupWithMembers(registry *chronicle.Registry) (readmodels.Model[GroupWithMembers], error) {
    return chronicle.RegisterReadModel[GroupWithMembers](registry)
}
```

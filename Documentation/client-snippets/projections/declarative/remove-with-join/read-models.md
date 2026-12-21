```go
import (
    "time"
    chronicle "github.com/cratis/chronicle.go"
)

type DecRWJGroupMembership struct {
    GroupID   string    `json:"groupID"`
    GroupName string    `json:"groupName"`
    GroupType string    `json:"groupType"`
    JoinedAt  time.Time `json:"joinedAt"`
    Role      string    `json:"role"`
}

type DecRWJUserProfile struct {
    ID           string                  `json:"id" chronicle:"key"`
    UserID       string                  `json:"userID"`
    Username     string                  `json:"username"`
    Email        string                  `json:"email"`
    RegisteredAt time.Time               `json:"registeredAt"`
    Memberships  []DecRWJGroupMembership `json:"memberships"`
}

func registerRemoveWithJoinModels(registry *chronicle.Registry) error {
    _, err := chronicle.RegisterReadModel[DecRWJUserProfile](registry)
    return err
}
```

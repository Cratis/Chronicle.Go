```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type InitialValuesUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type InitialValuesUserProfile struct {
    ID         string     `json:"id" chronicle:"key"`
    Name       string     `json:"name"`
    Email      string     `json:"email"`
    Status     string     `json:"status"`
    CreatedAt  time.Time  `json:"createdAt"`
    LastLogin  *time.Time `json:"lastLogin"`
    LoginCount int32      `json:"loginCount"`
    IsVerified bool       `json:"isVerified"`
}

func initialValuesUserProfile(
    model readmodels.Model[InitialValuesUserProfile],
    userCreated events.Type[InitialValuesUserCreated],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("initial-values-basic", model,
        projections.WithInitialValues(InitialValuesUserProfile{Name: "Unknown user", Status: "Inactive", CreatedAt: time.Unix(0, 0).UTC()}))
    projections.From(builder, userCreated, func(from *projections.FromBuilder[InitialValuesUserProfile, InitialValuesUserCreated]) {
        projections.Value(from, projections.Path[InitialValuesUserProfile, string]("status"), "Active")
        projections.Context(from, projections.Path[InitialValuesUserProfile, time.Time]("createdAt"), "occurred")
    })
    return builder.Build()
}
```

```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type AutoMapOffAccountRegistered struct {
    AccountName  string `json:"accountName"`
    ContactEmail string `json:"contactEmail"`
}

type AutoMapOffAccount struct {
    ID        string    `json:"id" chronicle:"key"`
    Name      string    `json:"name"`
    Email     string    `json:"email"`
    CreatedAt time.Time `json:"createdAt"`
}

func autoMapOffAccount(
    model readmodels.Model[AutoMapOffAccount],
    accountRegistered events.Type[AutoMapOffAccountRegistered],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("auto-map-disable", model,
        projections.NoAutoMap())
    projections.From(builder, accountRegistered, func(from *projections.FromBuilder[AutoMapOffAccount, AutoMapOffAccountRegistered]) {
        projections.Map(from, projections.Path[AutoMapOffAccount, string]("name"), projections.Path[AutoMapOffAccountRegistered, string]("accountName"))
        projections.Map(from, projections.Path[AutoMapOffAccount, string]("email"), projections.Path[AutoMapOffAccountRegistered, string]("contactEmail"))
        projections.Context(from, projections.Path[AutoMapOffAccount, time.Time]("createdAt"), "occurred")
    })
    return builder.Build()
}
```

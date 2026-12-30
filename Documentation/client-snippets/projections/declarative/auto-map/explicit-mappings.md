```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type AutoMapExpAccountOpened struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type AutoMapExpAccountEmailChanged struct {
    Email string `json:"email"`
}

type AutoMapExpAccount struct {
    ID        string    `json:"id" chronicle:"key"`
    Name      string    `json:"name"`
    Email     string    `json:"email"`
    Status    string    `json:"status"`
    CreatedAt time.Time `json:"createdAt"`
}

func autoMapExpAccount(
    model readmodels.Model[AutoMapExpAccount],
    accountOpened events.Type[AutoMapExpAccountOpened],
    accountEmailChanged events.Type[AutoMapExpAccountEmailChanged],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("auto-map-explicit-mappings", model)
    projections.From(builder, accountOpened, func(from *projections.FromBuilder[AutoMapExpAccount, AutoMapExpAccountOpened]) {
        projections.Value(from, projections.Path[AutoMapExpAccount, string]("status"), "Active")
        projections.Context(from, projections.Path[AutoMapExpAccount, time.Time]("createdAt"), "occurred")
    })
    projections.From(builder, accountEmailChanged, nil)
    return builder.Build()
}
```

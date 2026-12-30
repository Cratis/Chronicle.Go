```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type AutoMapUserCreated struct {
    Name  string `json:"name"`
    Email string `json:"email"`
}

type AutoMapUserRenamed struct {
    Name string `json:"name"`
}

type AutoMapUser struct {
    ID    string `json:"id" chronicle:"key"`
    Name  string `json:"name"`
    Email string `json:"email"`
}

func autoMapUser(
    model readmodels.Model[AutoMapUser],
    userCreated events.Type[AutoMapUserCreated],
    userRenamed events.Type[AutoMapUserRenamed],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("auto-map-basic", model)
    projections.From(builder, userCreated, nil)
    projections.From(builder, userRenamed, nil)
    return builder.Build()
}
```

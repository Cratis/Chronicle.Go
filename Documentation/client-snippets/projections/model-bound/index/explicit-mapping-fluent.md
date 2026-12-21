```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbIdxExpFAccountOpened struct {
    Name           string  `json:"name"`
    InitialBalance float64 `json:"initialBalance"`
}

type MbIdxExpFAccountInfo struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

func mbIdxExpFAccountInfo(
    model readmodels.Model[MbIdxExpFAccountInfo],
    accountOpened events.Type[MbIdxExpFAccountOpened],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("mbidxexpf", model)
    projections.From(builder, accountOpened, func(from *projections.FromBuilder[MbIdxExpFAccountInfo, MbIdxExpFAccountOpened]) {
        projections.Map(from, projections.Path[MbIdxExpFAccountInfo, float64]("balance"), projections.Path[MbIdxExpFAccountOpened, float64]("initialBalance"))
    })
    return builder.Build()
}
```

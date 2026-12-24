```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbIdxAutoFAccountOpened struct {
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

type MbIdxAutoFAccountInfo struct {
    ID      string  `json:"id" chronicle:"key"`
    Name    string  `json:"name"`
    Balance float64 `json:"balance"`
}

func mbIdxAutoFAccountInfo(
    model readmodels.Model[MbIdxAutoFAccountInfo],
    accountOpened events.Type[MbIdxAutoFAccountOpened],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("mbidxautof", model)
    projections.From(builder, accountOpened, nil)
    return builder.Build()
}
```

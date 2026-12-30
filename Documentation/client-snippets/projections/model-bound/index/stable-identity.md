```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type MbIdxStableAccountOpened struct {
    Name string `json:"name"`
}

type MbIdxStableRenamedAccountInfo struct {
    ID   string `json:"id" chronicle:"key"`
    Name string `json:"name"`
}

// Before a rename, this read model was Accounts.AccountInfo. Keep its previous projection
// identifier while renaming the Go type.
func mbIdxStableProjection(model readmodels.Model[MbIdxStableRenamedAccountInfo], opened events.Type[MbIdxStableAccountOpened]) projections.Declaration {
    return projections.ModelBound(model,
        projections.WithIdentifier("Accounts.AccountInfo"),
        projections.FromEvent(opened))
}
```

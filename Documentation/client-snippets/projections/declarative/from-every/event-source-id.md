```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclEveryCtxSrcAccountOpened struct {
    OwnerName string `json:"ownerName"`
}

type DeclEveryCtxSrcAccountSummary struct {
    ID        string `json:"id" chronicle:"key"`
    AccountId string `json:"accountId"`
    OwnerName string `json:"ownerName"`
}

func declEveryCtxSrcAccountSummary(
    model readmodels.Model[DeclEveryCtxSrcAccountSummary],
    accountOpened events.Type[DeclEveryCtxSrcAccountOpened],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("event-source-id-decleveryctxsrc", model)
    projections.From(builder, accountOpened, nil)
    projections.Every(builder, func(every *projections.EveryBuilder[DeclEveryCtxSrcAccountSummary]) {
        projections.EveryContext(every, projections.Path[DeclEveryCtxSrcAccountSummary, string]("accountId"), "eventSourceId")
    })
    return builder.Build()
}
```

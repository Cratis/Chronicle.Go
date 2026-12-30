```go
import (
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclAllCtxSrcAccountOpened struct {
    OwnerName string `json:"ownerName"`
}

type DeclAllCtxSrcAccountSummary struct {
    ID        string `json:"id" chronicle:"key"`
    AccountId string `json:"accountId"`
    OwnerName string `json:"ownerName"`
}

func declAllCtxSrcAccountSummary(
    model readmodels.Model[DeclAllCtxSrcAccountSummary],
    accountOpened events.Type[DeclAllCtxSrcAccountOpened],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("event-source-id-declallctxsrc", model)
    projections.From(builder, accountOpened, nil)
    projections.All(builder, func(every *projections.EveryBuilder[DeclAllCtxSrcAccountSummary]) {
        projections.EveryContext(every, projections.Path[DeclAllCtxSrcAccountSummary, string]("accountId"), "eventSourceId")
    })
    return builder.Build()
}
```

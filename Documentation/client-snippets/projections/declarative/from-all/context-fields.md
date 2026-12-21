```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclAllCtxAccountTouched struct {
    Reason string `json:"reason"`
}

type DeclAllCtxAccountAudit struct {
    ID                string    `json:"id" chronicle:"key"`
    LastUpdated       time.Time `json:"lastUpdated"`
    LastEventSequence uint64    `json:"lastEventSequence"`
    LastCorrelationId string    `json:"lastCorrelationId"`
}

func declAllCtxAccountAudit(
    model readmodels.Model[DeclAllCtxAccountAudit],
    accountTouched events.Type[DeclAllCtxAccountTouched],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("context-fields-declallctx", model)
    projections.From(builder, accountTouched, nil)
    projections.All(builder, func(every *projections.EveryBuilder[DeclAllCtxAccountAudit]) {
        projections.EveryContext(every, projections.Path[DeclAllCtxAccountAudit, time.Time]("lastUpdated"), "occurred")
        projections.EveryContext(every, projections.Path[DeclAllCtxAccountAudit, uint64]("lastEventSequence"), "sequenceNumber")
        projections.EveryContext(every, projections.Path[DeclAllCtxAccountAudit, string]("lastCorrelationId"), "correlationId")
    })
    return builder.Build()
}
```

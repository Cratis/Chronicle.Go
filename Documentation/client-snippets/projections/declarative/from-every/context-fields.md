```go
import (
    "time"
    "github.com/cratis/chronicle.go/events"
    "github.com/cratis/chronicle.go/projections"
    "github.com/cratis/chronicle.go/readmodels"
)

type DeclEveryCtxAccountTouched struct {
    Reason string `json:"reason"`
}

type DeclEveryCtxAccountAudit struct {
    ID                string    `json:"id" chronicle:"key"`
    LastUpdated       time.Time `json:"lastUpdated"`
    LastEventSequence uint64    `json:"lastEventSequence"`
    LastCorrelationId string    `json:"lastCorrelationId"`
}

func declEveryCtxAccountAudit(
    model readmodels.Model[DeclEveryCtxAccountAudit],
    accountTouched events.Type[DeclEveryCtxAccountTouched],
) (projections.Declaration, error) {
    builder := projections.NewBuilder("context-fields-decleveryctx", model)
    projections.From(builder, accountTouched, nil)
    projections.Every(builder, func(every *projections.EveryBuilder[DeclEveryCtxAccountAudit]) {
        projections.EveryContext(every, projections.Path[DeclEveryCtxAccountAudit, time.Time]("lastUpdated"), "occurred")
        projections.EveryContext(every, projections.Path[DeclEveryCtxAccountAudit, uint64]("lastEventSequence"), "sequenceNumber")
        projections.EveryContext(every, projections.Path[DeclEveryCtxAccountAudit, string]("lastCorrelationId"), "correlationId")
    })
    return builder.Build()
}
```
